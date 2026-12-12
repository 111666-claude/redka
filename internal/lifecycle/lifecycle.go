// Package lifecycle implements the durable lifecycle of database
// transaction generations and close/reopen cycles.
//
// Every writable transaction runs inside a generation: a journal row
// is inserted in the "processing" state within the same database
// transaction as the user changes, and a "committed" row follows
// before the transaction commits. If the transaction is rolled back,
// neither the changes nor the processing marker survive, and a
// "failed" row is persisted in a separate transaction. Thus after a
// reopen, journal state can be verified through ordinary queries and
// never depends on in-memory data.
//
// Closing the database writes its own close event in the journal.
// A close that fails to persist leaves the event in the "failed"
// state; the next reopen recovers stale events instead of republishing
// old results.
package lifecycle

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nalgeon/redka/internal/sqlx"
)

// Journal record kinds.
const (
	KindWrite Kind = 1 // writable transaction generation
	KindClose Kind = 2 // database close event
)

// Journal record states.
const (
	StateProcessing State = 1 // close started, not finalized
	StateCommitted  State = 2 // write transaction committed
	StateFailed     State = 3 // write transaction or close failed
	StateClosed     State = 4 // close completed safely
	StateRecovered  State = 5 // stale processing event finalized on reopen
)

// Sentinel errors returned by the lifecycle manager.
var (
	// ErrClosed is returned when an operation is attempted
	// after the database started closing or is already closed.
	ErrClosed = errors.New("lifecycle: database is closed")
	// ErrInFlight is returned when a close deadline expires
	// while read views are still in progress.
	ErrInFlight = errors.New("lifecycle: close timed out with in-flight views")
)

// Kind identifies what a journal record describes.
type Kind int

// State is the lifecycle state of a journal record.
type State int

// String returns the human-readable state name.
func (s State) String() string {
	switch s {
	case StateProcessing:
		return "processing"
	case StateCommitted:
		return "committed"
	case StateFailed:
		return "failed"
	case StateClosed:
		return "closed"
	case StateRecovered:
		return "recovered"
	default:
		return "unknown"
	}
}

// String returns the human-readable kind name.
func (k Kind) String() string {
	switch k {
	case KindWrite:
		return "write"
	case KindClose:
		return "close"
	default:
		return "unknown"
	}
}

// Record is a durable lifecycle journal entry.
type Record struct {
	ID       int64
	Gen      int64
	Kind     Kind
	State    State
	ReadOnly bool
	Detail   string
	MTime    time.Time
}

// CloseResult reports how a close completed.
type CloseResult struct {
	// Gen is the generation assigned to this close attempt.
	Gen int64
	// Safe is true when the close event was persisted as "closed"
	// and every in-flight read view finished before the deadline.
	Safe bool
	// State is the final journal state of the close event
	// (closed, failed or recovered).
	State State
	// InFlight is the number of read views still running
	// when the close deadline expired.
	InFlight int
	// Err holds the persistence or shutdown error, if any.
	Err error
}

//go:embed sqlite.sql postgres.sql
var schemaFS embed.FS

// Manager coordinates transaction generations, read views and
// close/reopen cycles. It is safe for concurrent use.
type Manager struct {
	dialect  sqlx.Dialect
	rw       *sql.DB
	ro       *sql.DB
	timeout  time.Duration
	readOnly bool

	mu         sync.Mutex
	gen        int64          // last assigned generation
	closing    bool           // a close is in progress
	closed     bool           // the manager is fully closed
	closeGen   int64          // generation of the current/last close
	closeRes   *CloseResult   // result of the first shutdown, cached for reentry
	shutdownCh chan struct{}  // closed when the first shutdown finalizes
	views      sync.WaitGroup // in-flight read views
	viewsN     int            // read views started (guarded by mu)

	// failNext, when non-nil, is invoked before persisting the close
	// event. Returning an error forces the close down the failed path.
	// It exists for tests and is never set in production code.
	failNext func() error
}

// SetFailNext installs a test hook that forces the next shutdown
// down the failed path when hook returns a non-nil error.
func (m *Manager) SetFailNext(hook func() error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failNext = hook
}

// New creates a lifecycle manager over the given handles and
// initializes the journal: creates the schema if needed, recovers
// any stale close events left by a crash or a failed close, and
// loads the last generation counter.
func New(dialect sqlx.Dialect, rw, ro *sql.DB, timeout time.Duration, readOnly bool) (*Manager, error) {
	m := &Manager{
		dialect:    dialect,
		rw:         rw,
		ro:         ro,
		timeout:    timeout,
		readOnly:   readOnly,
		shutdownCh: make(chan struct{}),
	}
	if !readOnly {
		if err := m.createSchema(); err != nil {
			return nil, err
		}
		if err := m.recoverStale(); err != nil {
			return nil, err
		}
		gen, err := m.lastGen()
		if err != nil {
			return nil, err
		}
		m.gen = gen
	}
	return m, nil
}

// ReadOnly reports whether the manager backs a read-only database.
func (m *Manager) ReadOnly() bool {
	return m.readOnly
}

// State returns the current in-memory lifecycle state:
// "processing" while a close is in progress, "closed" after it
// finalized, or "committed" during normal operation.
func (m *Manager) State() State {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch {
	case m.closed:
		return StateClosed
	case m.closing:
		return StateProcessing
	default:
		return StateCommitted
	}
}

// ActiveGens reports whether any generation work is still in flight.
// Only read views can be in flight after writes stop, because write
// transactions complete synchronously.
func (m *Manager) ActiveGens() (views int, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.viewsN, m.viewsN > 0
}

// ExecWrite runs f inside a writable transaction and journals its
// generation. The processing and committed markers are written in the
// same transaction as the user changes, so a committed journal row is
// only ever visible together with the data it describes. A rolled back
// transaction leaves no partial data and gets a durable failed row,
// written only after the original transaction released its connection.
func (m *Manager) ExecWrite(ctx context.Context, f func(sqlx.Tx) error) (retErr error) {
	m.mu.Lock()
	if m.closing || m.closed {
		m.mu.Unlock()
		return ErrClosed
	}
	m.gen++
	gen := m.gen
	m.mu.Unlock()

	sqlTx, err := m.rw.BeginTx(ctx, nil)
	if err != nil {
		m.recordFailure(KindWrite, gen, err)
		return err
	}

	// The transaction must be finalized (committed or rolled back)
	// before any other write takes a connection from the pool —
	// the writable pool allows a single connection.
	committed := false
	defer func() {
		if !committed {
			_ = sqlTx.Rollback()
		}
	}()

	now := time.Now().UnixMilli()
	if _, err = sqlTx.Exec(m.sql().insert,
		gen, int(KindWrite), int(StateProcessing), boolInt(m.readOnly), "", now); err != nil {
		m.recordFailure(KindWrite, gen, err)
		return err
	}

	if err = f(sqlTx); err != nil {
		// Roll back first, then journal the failure in a fresh
		// transaction so the two never compete for the single
		// writable connection.
		_ = sqlTx.Rollback()
		committed = true // suppress the deferred rollback
		m.recordFailure(KindWrite, gen, err)
		return err
	}

	now = time.Now().UnixMilli()
	if _, err = sqlTx.Exec(m.sql().insert,
		gen, int(KindWrite), int(StateCommitted), boolInt(m.readOnly), "", now); err != nil {
		m.recordFailure(KindWrite, gen, err)
		return err
	}

	if err = sqlTx.Commit(); err != nil {
		committed = true
		m.recordFailure(KindWrite, gen, err)
		return err
	}
	committed = true
	return nil
}

// ExecView runs f inside a read-only transaction. Views are tracked
// so a closing database waits for them to reach a definite end instead
// of closing the handle underneath them.
func (m *Manager) ExecView(ctx context.Context, f func(sqlx.Tx) error) error {
	m.mu.Lock()
	if m.closing || m.closed {
		m.mu.Unlock()
		return ErrClosed
	}
	m.views.Add(1)
	m.viewsN++
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.viewsN--
		m.mu.Unlock()
		m.views.Done()
	}()

	sqlTx, err := m.ro.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = sqlTx.Rollback() }()

	if err = f(sqlTx); err != nil {
		return err
	}
	return sqlTx.Commit()
}

// Shutdown performs a unified close: rejects new operations, waits for
// in-flight read views to finish (up to the given grace period), then
// persists and finalizes the close event in the journal. It is safe to
// call concurrently and more than once; repeated calls return the
// result of the first attempt without republishing it.
func (m *Manager) Shutdown(grace time.Duration) CloseResult {
	m.mu.Lock()
	if m.closeRes != nil {
		// A repeated shutdown returns the cached first result
		// without touching the (possibly closed) SQL handles.
		res := *m.closeRes
		m.mu.Unlock()
		return res
	}
	if m.closed || m.closing {
		// A first shutdown is in progress. Wait for it to finalize
		// and return its actual result rather than guessing.
		done := m.shutdownCh
		m.mu.Unlock()
		<-done
		m.mu.Lock()
		res := *m.closeRes
		m.mu.Unlock()
		return res
	}
	m.closing = true
	m.gen++
	m.closeGen = m.gen
	gen := m.closeGen
	m.mu.Unlock()

	// In-flight read views get a definite end: wait for them.
	waitDone := make(chan struct{})
	go func() {
		m.views.Wait()
		close(waitDone)
	}()
	var timedOut bool
	if grace <= 0 {
		grace = m.timeout
	}
	select {
	case <-waitDone:
	case <-time.After(grace):
		timedOut = true
	}

	m.mu.Lock()
	inFlight := m.viewsN
	m.mu.Unlock()

	// Read-only databases have no journal to update.
	if m.readOnly {
		m.mu.Lock()
		m.closing = false
		m.closed = true
		m.mu.Unlock()
		res := CloseResult{Gen: gen, State: StateClosed, Safe: !timedOut, InFlight: inFlight}
		if timedOut {
			res.Safe = false
			res.Err = fmt.Errorf("%w: %d view(s) pending", ErrInFlight, inFlight)
		}
		return m.cacheResult(res)
	}

	// Optional failure injection for tests.
	var failErr error
	if m.failNext != nil {
		failErr = m.failNext()
	}

	// Persist the close event. A failed attempt is itself durable,
	// so the next reopen can recover it instead of guessing.
	state := StateClosed
	detail := ""
	if failErr != nil {
		state = StateFailed
		detail = failErr.Error()
	}
	err := m.insertEvent(KindClose, state, gen, detail)
	if err != nil && failErr == nil {
		state = StateFailed
		detail = err.Error()
		// Best effort: make the failure itself auditable.
		_ = m.insertEvent(KindClose, StateFailed, gen, detail)
	}

	m.mu.Lock()
	m.closing = false
	m.closed = true
	m.mu.Unlock()

	safe := err == nil && failErr == nil && !timedOut
	res := CloseResult{
		Gen:      gen,
		Safe:     safe,
		State:    state,
		InFlight: inFlight,
	}
	if failErr != nil {
		res.Err = failErr
	} else {
		res.Err = err
	}
	if timedOut && res.Err == nil {
		res.Err = fmt.Errorf("%w: %d view(s) pending", ErrInFlight, inFlight)
	}
	return m.cacheResult(res)
}

// cacheResult stores the first shutdown result so repeated calls
// return it without querying handles that may already be closed,
// and unblocks any shutdown waiting on the first one.
func (m *Manager) cacheResult(res CloseResult) CloseResult {
	m.mu.Lock()
	cp := res
	m.closeRes = &cp
	close(m.shutdownCh)
	m.mu.Unlock()
	return res
}

// IsClosed reports whether the manager finished shutting down.
func (m *Manager) IsClosed() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closed
}

// IsClosing reports whether a shutdown is in progress.
func (m *Manager) IsClosing() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closing
}

// LastClose returns the most recent close event, or a zero Record
// and false if the database never closed. The answer comes from the
// durable journal, not from process memory.
func (m *Manager) LastClose() (Record, bool, error) {
	if m.readOnly {
		return Record{}, false, nil
	}
	return m.lastEvent(KindClose)
}

// LastResult returns the current generation counter and the terminal
// journal state recorded for it. A generation with no terminal row
// (for example a process that crashed mid-transaction) reports
// StateProcessing.
func (m *Manager) LastResult() (gen int64, state State, err error) {
	m.mu.Lock()
	gen = m.gen
	m.mu.Unlock()
	if m.readOnly || gen == 0 {
		return gen, StateProcessing, nil
	}
	recs, err := m.History(gen, gen)
	if err != nil {
		return gen, StateProcessing, err
	}
	state = StateProcessing
	for _, r := range recs {
		if r.State != StateProcessing {
			state = r.State
		}
	}
	return gen, state, nil
}

// History returns journal records in the given generation range
// (inclusive), ordered by insertion. Pass zero for both bounds to
// read the whole journal.
func (m *Manager) History(fromGen, toGen int64) ([]Record, error) {
	if m.readOnly {
		return nil, nil
	}
	var (
		rows *sql.Rows
		err  error
	)
	switch {
	case fromGen == 0 && toGen == 0:
		rows, err = m.ro.Query(m.sql().selectAll)
	case toGen == 0:
		rows, err = m.ro.Query(m.sql().selectFrom, fromGen)
	default:
		rows, err = m.ro.Query(m.sql().selectRange, fromGen, toGen)
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var recs []Record
	for rows.Next() {
		r, err := scanRecord(rows)
		if err != nil {
			return nil, err
		}
		recs = append(recs, r)
	}
	return recs, rows.Err()
}

// CloseHistory returns all close events, oldest first.
func (m *Manager) CloseHistory() ([]Record, error) {
	if m.readOnly {
		return nil, nil
	}
	rows, err := m.ro.Query(m.sql().selectKind, int(KindClose))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var recs []Record
	for rows.Next() {
		r, err := scanRecord(rows)
		if err != nil {
			return nil, err
		}
		recs = append(recs, r)
	}
	return recs, rows.Err()
}

// createSchema creates the journal tables if they do not exist.
func (m *Manager) createSchema() error {
	name := "sqlite.sql"
	if m.dialect == sqlx.DialectPostgres {
		name = "postgres.sql"
	}
	schema, err := schemaFS.ReadFile(name)
	if err != nil {
		return err
	}
	_, err = m.rw.Exec(string(schema))
	return err
}

// recoverStale finalizes close events left in the processing state
// by a crash or a failed close. Each stale generation is marked as
// recovered and gets an auditable recovery event, so the next close
// starts a fresh generation and never republishes an old result.
func (m *Manager) recoverStale() error {
	tx, err := m.rw.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	// Collect the stale generations before touching them.
	rows, err := tx.Query(m.sql().staleGens)
	if err != nil {
		return err
	}
	var gens []int64
	for rows.Next() {
		var gen int64
		if err = rows.Scan(&gen); err != nil {
			_ = rows.Close()
			return err
		}
		gens = append(gens, gen)
	}
	if err = rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err = rows.Close(); err != nil {
		return err
	}
	if len(gens) == 0 {
		return nil
	}

	now := time.Now().UnixMilli()
	if _, err = tx.Exec(m.sql().recoverStale, int(StateRecovered), now); err != nil {
		return err
	}
	for _, gen := range gens {
		_, err = tx.Exec(m.sql().insert,
			gen, int(KindClose), int(StateRecovered), boolInt(m.readOnly),
			"recovered stale close on reopen", now)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

// lastGen loads the highest generation from the durable journal.
func (m *Manager) lastGen() (int64, error) {
	var gen sql.NullInt64
	err := m.ro.QueryRow(m.sql().maxGen).Scan(&gen)
	if err != nil {
		return 0, err
	}
	return gen.Int64, nil
}

// lastEvent returns the most recent record of the given kind.
func (m *Manager) lastEvent(kind Kind) (Record, bool, error) {
	var (
		r        Record
		k        int
		state    int
		readOnly int
		mtime    int64
	)
	err := m.ro.QueryRow(m.sql().lastByKind, int(kind)).Scan(
		&r.ID, &r.Gen, &k, &state, &readOnly, &r.Detail, &mtime)
	if errors.Is(err, sql.ErrNoRows) {
		return Record{}, false, nil
	}
	if err != nil {
		return Record{}, false, err
	}
	r.Kind = Kind(k)
	r.State = State(state)
	r.ReadOnly = readOnly != 0
	r.MTime = time.UnixMilli(mtime)
	return r, true, nil
}

// insertEvent writes a single journal row in its own transaction.
func (m *Manager) insertEvent(kind Kind, state State, gen int64, detail string) error {
	tx, err := m.rw.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	_, err = tx.Exec(m.sql().insert,
		gen, int(kind), int(state), boolInt(m.readOnly), detail, time.Now().UnixMilli())
	if err != nil {
		return err
	}
	return tx.Commit()
}

// recordFailure persists a failed generation. It never returns an
// error: failures of the failure path are surfaced through the
// original operation error, and a missing failed row is still safe
// because the rolled-back transaction left no data behind.
func (m *Manager) recordFailure(kind Kind, gen int64, cause error) {
	if m.readOnly || cause == nil {
		return
	}
	_ = m.insertEvent(kind, StateFailed, gen, cause.Error())
}

// boolInt converts a boolean to the integer stored in the journal.
func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
