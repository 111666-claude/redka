//go:build sqlite3

package redka_test

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/nalgeon/be"
	"github.com/nalgeon/redka"
)

// openFileDB opens a file-based database in a fresh temp directory.
func openFileDB(t testing.TB) (*redka.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "redka.db")
	db, err := redka.Open(path, nil)
	be.Err(t, err, nil)
	return db, path
}

func TestLifecycle_commitFailureProcessingStates(t *testing.T) {
	db, _ := openFileDB(t)
	defer func() { _ = db.Close() }()

	// A committed generation is visible together with its data.
	err := db.Update(func(tx *redka.Tx) error {
		return tx.Str().Set("name", "alice")
	})
	be.Err(t, err, nil)

	gen, state, err := db.Lifecycle().LastResult()
	be.Err(t, err, nil)
	be.True(t, gen > 0)
	be.Equal(t, state, redka.StateCommitted)

	// A failed generation rolls back and is durably marked failed.
	boom := errors.New("boom")
	err = db.Update(func(tx *redka.Tx) error {
		_ = tx.Str().Set("name", "bob")
		return boom
	})
	be.Equal(t, err, boom)

	gen2, state2, err := db.Lifecycle().LastResult()
	be.Err(t, err, nil)
	be.True(t, gen2 > gen)
	be.Equal(t, state2, redka.StateFailed)

	// The failed change never became visible.
	val, err := db.Str().Get("name")
	be.Err(t, err, nil)
	be.Equal(t, val.String(), "alice")

	// The journal distinguishes all three states.
	recs, err := db.Lifecycle().History(0, 0)
	be.Err(t, err, nil)
	states := map[redka.LifecycleState]bool{}
	for _, r := range recs {
		states[r.State] = true
	}
	be.True(t, states[redka.StateProcessing])
	be.True(t, states[redka.StateCommitted])
	be.True(t, states[redka.StateFailed])
}

func TestLifecycle_reopenSeesOnlyCompletedTransactions(t *testing.T) {
	db, path := openFileDB(t)

	be.Err(t, db.Str().Set("k1", "v1"), nil)
	be.Err(t, db.Update(func(tx *redka.Tx) error {
		be.Err(t, tx.Str().Set("k2", "v2"), nil)
		_, err := tx.Hash().Set("h1", "f", "x")
		return err
	}), nil)
	// An unfinished (rolled back) change.
	be.Equal(t, db.Update(func(tx *redka.Tx) error {
		_ = tx.Str().Set("k3", "v3")
		return errors.New("rollback")
	}) != nil, true)

	res := db.Shutdown(time.Second)
	be.Equal(t, res.Safe, true)
	be.Equal(t, res.State, redka.StateClosed)

	// Reopen: only complete transaction results are visible.
	db2, err := redka.Open(path, nil)
	be.Err(t, err, nil)
	defer func() { _ = db2.Close() }()

	val, err := db2.Str().Get("k1")
	be.Err(t, err, nil)
	be.Equal(t, val.String(), "v1")
	val, err = db2.Str().Get("k2")
	be.Err(t, err, nil)
	be.Equal(t, val.String(), "v2")

	// Key type comes from the complete generation, not a guess.
	key, err := db2.Key().Get("h1")
	be.Err(t, err, nil)
	be.Equal(t, key.Type, redka.TypeHash)

	_, err = db2.Str().Get("k3")
	be.Equal(t, err, redka.ErrNotFound)

	// The previous close is verifiable through the query entry.
	rec, ok, err := db2.Lifecycle().LastClose()
	be.Err(t, err, nil)
	be.Equal(t, ok, true)
	be.Equal(t, rec.State, redka.StateClosed)
	be.Equal(t, rec.ReadOnly, false)
}

func TestLifecycle_readOnlyReopenPreservesViewSemantics(t *testing.T) {
	db, path := openFileDB(t)
	be.Err(t, db.Str().Set("name", "alice"), nil)
	be.Err(t, db.Close(), nil)

	ro, err := redka.OpenRead(path, nil)
	be.Err(t, err, nil)

	// Reads work.
	val, err := ro.Str().Get("name")
	be.Err(t, err, nil)
	be.Equal(t, val.String(), "alice")

	// Key enumeration works.
	keys, err := ro.Key().Keys("*")
	be.Err(t, err, nil)
	be.Equal(t, len(keys), 1)

	// The read-only flag is reflected in the manager.
	be.Equal(t, ro.Lifecycle().ReadOnly(), true)

	// Writes are still rejected with the driver error.
	err = ro.Str().Set("name", "bob")
	be.True(t, err != nil)

	res := ro.Shutdown(time.Second)
	be.Equal(t, res.Safe, true)
}

func TestLifecycle_inFlightViewGetsDefiniteEnd(t *testing.T) {
	db, _ := openFileDB(t)
	be.Err(t, db.Str().Set("k", "v"), nil)

	entered := make(chan struct{})
	release := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = db.View(func(tx *redka.Tx) error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered

	// The close reports the unsafe outcome while the view is pending.
	res := db.Shutdown(50 * time.Millisecond)
	be.Equal(t, res.Safe, false)
	be.True(t, res.InFlight >= 1)
	be.True(t, errors.Is(res.Err, redka.ErrInFlight))

	close(release)
	wg.Wait()

	// Subsequent operations fail with the closed error.
	err := db.View(func(tx *redka.Tx) error { return nil })
	be.True(t, errors.Is(err, redka.ErrClosed))
}

func TestLifecycle_failedCloseAllowsRecovery(t *testing.T) {
	db, path := openFileDB(t)
	be.Err(t, db.Str().Set("k", "v"), nil)

	// Force the close journal write to fail by closing the writable
	// handle underneath the manager first.
	be.Err(t, db.SQL().RW.Close(), nil)

	res := db.Shutdown(time.Second)
	be.Equal(t, res.Safe, false)
	be.True(t, res.Err != nil)

	// The file locks are released and the database can be reopened.
	db2, err := redka.Open(path, nil)
	be.Err(t, err, nil)
	defer func() { _ = db2.Close() }()

	val, err := db2.Str().Get("k")
	be.Err(t, err, nil)
	be.Equal(t, val.String(), "v")
}

func TestLifecycle_closeIsIdempotent(t *testing.T) {
	db, path := openFileDB(t)

	first := db.Shutdown(time.Second)
	second := db.Shutdown(time.Second)
	be.Equal(t, first.Gen, second.Gen)
	be.Equal(t, second.Safe, true)
	be.Err(t, second.Err, nil)

	// Close reports the same safe result rather than a fresh error.
	be.Err(t, db.Close(), nil)

	// After reopen, the durable journal shows the close event was
	// published exactly once (verification does not rely on the
	// closed in-process handles).
	db2, err := redka.Open(path, nil)
	be.Err(t, err, nil)
	defer func() { _ = db2.Close() }()

	history, err := db2.Lifecycle().History(first.Gen, first.Gen)
	be.Err(t, err, nil)
	be.Equal(t, len(history), 1)
	be.Equal(t, history[0].State, redka.StateClosed)
}

func TestLifecycle_crashRecoveryOnReopen(t *testing.T) {
	db, path := openFileDB(t)
	be.Err(t, db.Str().Set("k", "v"), nil)

	// Simulate a crash after a processing close marker was written:
	// drop the handles without running the normal shutdown.
	raw := db.SQL()
	_, err := raw.RW.Exec(
		"insert into lifecycle (gen, kind, state, readonly, detail, mtime) values (999, 2, 1, 0, '', ?)",
		time.Now().UnixMilli())
	be.Err(t, err, nil)
	be.Err(t, raw.RW.Close(), nil)
	be.Err(t, raw.RO.Close(), nil)

	db2, err := redka.Open(path, nil)
	be.Err(t, err, nil)
	defer func() { _ = db2.Close() }()

	recs, err := db2.Lifecycle().History(999, 999)
	be.Err(t, err, nil)
	var recovered int
	for _, r := range recs {
		if r.State == redka.StateRecovered {
			recovered++
		}
	}
	be.True(t, recovered >= 1)

	// Data is intact and the next close is fresh.
	val, err := db2.Str().Get("k")
	be.Err(t, err, nil)
	be.Equal(t, val.String(), "v")
	res := db2.Shutdown(time.Second)
	be.Equal(t, res.Safe, true)
	be.True(t, res.Gen > 999)
}

func TestLifecycle_maintenanceKeepsJournalSemantics(t *testing.T) {
	db, _ := openFileDB(t)
	defer func() { _ = db.Close() }()

	be.Err(t, db.Update(func(tx *redka.Tx) error {
		return tx.Str().SetExpire("ephemeral", "x", 50*time.Millisecond)
	}), nil)
	be.Err(t, db.Str().Set("keep", "y"), nil)

	// DeleteAll is a maintenance operation; the journal history
	// remains available for verification afterwards.
	before, err := db.Lifecycle().History(0, 0)
	be.Err(t, err, nil)
	be.True(t, len(before) > 0)

	be.Err(t, db.Key().DeleteAll(), nil)

	after, err := db.Lifecycle().History(0, 0)
	be.Err(t, err, nil)
	be.Equal(t, len(after), len(before))

	n, err := db.Key().Len()
	be.Err(t, err, nil)
	be.Equal(t, n, 0)

	// New generations still work after the maintenance operation.
	be.Err(t, db.Update(func(tx *redka.Tx) error {
		return tx.Str().Set("after", "z")
	}), nil)
	val, err := db.Str().Get("after")
	be.Err(t, err, nil)
	be.Equal(t, val.String(), "z")
}
