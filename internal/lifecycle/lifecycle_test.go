//go:build sqlite3

package lifecycle

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"

	"github.com/nalgeon/be"
	"github.com/nalgeon/redka/internal/sqlx"
)

// openManager creates a manager backed by a fresh temporary file.
// A file is required (rather than the memdb VFS) because the manager
// works with two independent connection pools that must share data.
func openManager(t testing.TB, readOnly bool) (*Manager, *sql.DB, *sql.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "lifecycle.db")
	rw, err := sql.Open("sqlite3", "file:"+path)
	be.Err(t, err, nil)
	// A read-only handle requires the file to exist, so make sure
	// the read-only tests start from an existing database.
	if readOnly {
		be.Err(t, rw.Ping(), nil)
	}
	ro, err := sql.Open("sqlite3", "file:"+path+"?mode=ro")
	be.Err(t, err, nil)
	t.Cleanup(func() {
		_ = rw.Close()
		_ = ro.Close()
	})
	m, err := New(sqlx.DialectSqlite, rw, ro, time.Second, readOnly)
	be.Err(t, err, nil)
	return m, rw, ro, path
}

// reopenManager opens new handles over the same file and recreates
// the manager, simulating a process restart.
func reopenManager(t testing.TB, path string) (*Manager, *sql.DB, *sql.DB) {
	t.Helper()
	rw, err := sql.Open("sqlite3", "file:"+path)
	be.Err(t, err, nil)
	ro, err := sql.Open("sqlite3", "file:"+path+"?mode=ro")
	be.Err(t, err, nil)
	t.Cleanup(func() {
		_ = rw.Close()
		_ = ro.Close()
	})
	m, err := New(sqlx.DialectSqlite, rw, ro, time.Second, false)
	be.Err(t, err, nil)
	return m, rw, ro
}

func TestExecWrite_commitJournalsGeneration(t *testing.T) {
	m, _, _, _ := openManager(t, false)

	err := m.ExecWrite(context.Background(), func(tx sqlx.Tx) error {
		_, err := tx.Exec("create table if not exists t (id integer)")
		be.Err(t, err, nil)
		_, err = tx.Exec("insert into t values (1)")
		return err
	})
	be.Err(t, err, nil)

	gen, state, err := m.LastResult()
	be.Err(t, err, nil)
	be.Equal(t, gen, int64(1))
	be.Equal(t, state, StateCommitted)

	recs, err := m.History(0, 0)
	be.Err(t, err, nil)
	be.Equal(t, len(recs), 2)
	be.Equal(t, recs[0].Gen, int64(1))
	be.Equal(t, recs[0].Kind, KindWrite)
	be.Equal(t, recs[0].State, StateProcessing)
	be.Equal(t, recs[1].State, StateCommitted)
}

func TestExecWrite_rollbackJournalsFailure(t *testing.T) {
	m, rw, _, _ := openManager(t, false)
	_, err := rw.Exec("create table t (id integer primary key)")
	be.Err(t, err, nil)

	wantErr := errors.New("boom")
	err = m.ExecWrite(context.Background(), func(tx sqlx.Tx) error {
		_, _ = tx.Exec("insert into t values (1)")
		return wantErr
	})
	be.Equal(t, err, wantErr)

	// The user change did not survive the rollback.
	var n int
	err = rw.QueryRow("select count(*) from t").Scan(&n)
	be.Err(t, err, nil)
	be.Equal(t, n, 0)

	// The failure is durable and auditable.
	gen, state, err := m.LastResult()
	be.Err(t, err, nil)
	be.Equal(t, gen, int64(1))
	be.Equal(t, state, StateFailed)

	recs, err := m.History(1, 1)
	be.Err(t, err, nil)
	be.Equal(t, len(recs), 1)
	be.Equal(t, recs[0].State, StateFailed)
	be.Equal(t, recs[0].Detail, "boom")
}

func TestExecWrite_rejectsAfterClose(t *testing.T) {
	m, _, _, _ := openManager(t, false)
	res := m.Shutdown(time.Second)
	be.Equal(t, res.Safe, true)

	err := m.ExecWrite(context.Background(), func(sqlx.Tx) error { return nil })
	be.Equal(t, err, ErrClosed)

	err = m.ExecView(context.Background(), func(sqlx.Tx) error { return nil })
	be.Equal(t, err, ErrClosed)
}

func TestExecView_trackedAndWaitedOn(t *testing.T) {
	m, _, _, _ := openManager(t, false)

	entered := make(chan struct{})
	release := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = m.ExecView(context.Background(), func(sqlx.Tx) error {
			close(entered)
			<-release
			return nil
		})
	}()

	<-entered
	views, active := m.ActiveGens()
	be.Equal(t, active, true)
	be.Equal(t, views, 1)

	// A short grace expires while the view is still running.
	res := m.Shutdown(50 * time.Millisecond)
	be.Equal(t, res.Safe, false)
	be.Equal(t, res.InFlight, 1)
	be.True(t, errors.Is(res.Err, ErrInFlight))

	// Let the view finish; it got a definite end rather than
	// a closed handle underneath it.
	close(release)
	wg.Wait()
}

func TestShutdown_safeCloseIsDurable(t *testing.T) {
	m, _, _, _ := openManager(t, false)

	res := m.Shutdown(time.Second)
	be.Equal(t, res.Safe, true)
	be.Equal(t, res.State, StateClosed)
	be.Err(t, res.Err, nil)
	be.True(t, res.Gen > 0)

	rec, ok, err := m.LastClose()
	be.Err(t, err, nil)
	be.Equal(t, ok, true)
	be.Equal(t, rec.Kind, KindClose)
	be.Equal(t, rec.State, StateClosed)
	be.Equal(t, rec.Gen, res.Gen)

	history, err := m.CloseHistory()
	be.Err(t, err, nil)
	be.Equal(t, len(history), 1)
}

func TestShutdown_failedCloseIsRecoverable(t *testing.T) {
	m, rw, ro, path := openManager(t, false)
	m.SetFailNext(func() error {
		// Simulate a persistence failure at close time.
		return errors.New("disk is full")
	})

	res := m.Shutdown(time.Second)
	be.Equal(t, res.Safe, false)
	be.Equal(t, res.State, StateFailed)
	failedGen := res.Gen

	// A failed close still releases the handles, allowing recovery.
	be.Err(t, rw.Close(), nil)
	be.Err(t, ro.Close(), nil)

	// Reopen over the same file: the failed close stays auditable
	// in the durable journal; recovery does not republish it.
	m2, _, _ := reopenManager(t, path)
	recs, err := m2.History(failedGen, failedGen)
	be.Err(t, err, nil)
	var sawFailed bool
	for _, r := range recs {
		if r.State == StateFailed {
			sawFailed = true
			be.Equal(t, r.Detail, "disk is full")
		}
	}
	be.True(t, sawFailed)

	// The next close uses a fresh generation.
	res2 := m2.Shutdown(time.Second)
	be.Equal(t, res2.Safe, true)
	be.True(t, res2.Gen > failedGen)
}

func TestShutdown_crashWithProcessingRowIsRecovered(t *testing.T) {
	m, rw, ro, path := openManager(t, false)
	m.mu.Lock()
	crashGen := m.gen + 1
	m.mu.Unlock()

	// Emulate a process that crashed after writing the processing
	// marker but before finalizing the close event.
	_, err := rw.Exec(
		"insert into lifecycle (gen, kind, state, readonly, detail, mtime) values (?, 2, 1, 0, '', ?)",
		crashGen, time.Now().UnixMilli())
	be.Err(t, err, nil)
	be.Err(t, rw.Close(), nil)
	be.Err(t, ro.Close(), nil)

	m2, _, _ := reopenManager(t, path)
	recs, err := m2.History(crashGen, crashGen)
	be.Err(t, err, nil)
	be.True(t, len(recs) >= 2)
	be.Equal(t, recs[0].State, StateRecovered)
	be.Equal(t, recs[1].State, StateRecovered)
	be.Equal(t, recs[1].Kind, KindClose)

	gen, _, err := m2.LastResult()
	be.Err(t, err, nil)
	be.True(t, gen >= crashGen)
}

func TestShutdown_idempotent(t *testing.T) {
	m, _, _, _ := openManager(t, false)

	first := m.Shutdown(time.Second)
	second := m.Shutdown(time.Second)
	be.Equal(t, first.Gen, second.Gen)
	be.Equal(t, second.Safe, true)
}

func TestShutdown_concurrentCallsCollapse(t *testing.T) {
	m, _, _, _ := openManager(t, false)

	var wg sync.WaitGroup
	results := make([]CloseResult, 4)
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = m.Shutdown(time.Second)
		}(i)
	}
	wg.Wait()

	for _, r := range results {
		be.Equal(t, r.Gen, results[0].Gen)
		be.Equal(t, r.Safe, true)
	}
	history, err := m.CloseHistory()
	be.Err(t, err, nil)
	be.Equal(t, len(history), 1)
}

func TestReadOnly_hasNoJournal(t *testing.T) {
	m, _, _, _ := openManager(t, true)

	// Reads work without any journal writes.
	err := m.ExecView(context.Background(), func(sqlx.Tx) error { return nil })
	be.Err(t, err, nil)

	recs, err := m.History(0, 0)
	be.Err(t, err, nil)
	be.Equal(t, len(recs), 0)

	_, ok, err := m.LastClose()
	be.Err(t, err, nil)
	be.Equal(t, ok, false)

	res := m.Shutdown(time.Second)
	be.Equal(t, res.Safe, true)
	be.Equal(t, res.State, StateClosed)
}

func TestGenerations_monotonicAcrossReopen(t *testing.T) {
	m, rw, ro, path := openManager(t, false)
	be.Err(t, m.ExecWrite(context.Background(), func(sqlx.Tx) error { return nil }), nil)
	be.Err(t, m.ExecWrite(context.Background(), func(sqlx.Tx) error { return nil }), nil)
	res := m.Shutdown(time.Second)
	be.True(t, res.Gen >= 2)
	be.Err(t, rw.Close(), nil)
	be.Err(t, ro.Close(), nil)

	m2, _, _ := reopenManager(t, path)
	be.Err(t, m2.ExecWrite(context.Background(), func(sqlx.Tx) error { return nil }), nil)
	gen, state, err := m2.LastResult()
	be.Err(t, err, nil)
	be.True(t, gen > res.Gen)
	be.Equal(t, state, StateCommitted)
}
