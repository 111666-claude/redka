//go:build sqlite3

package rset_test

import (
	"database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"github.com/nalgeon/be"
	"github.com/nalgeon/redka"
	"github.com/nalgeon/redka/internal/core"
)

// openRaw opens a plain SQL connection to the same database file.
func openRaw(t *testing.T, path string) *sql.DB {
	t.Helper()
	raw, err := sql.Open("sqlite3", "file:"+path)
	be.Err(t, err, nil)
	t.Cleanup(func() { _ = raw.Close() })
	return raw
}

// TestScanSnapshotState checks that the scan progress and failure history
// are persisted in the database and can be read with plain SQL,
// independently of any in-process state.
func TestScanSnapshotState(t *testing.T) {
	path := t.TempDir() + "/redka.db"
	db, err := redka.Open(path, nil)
	be.Err(t, err, nil)
	defer func() { _ = db.Close() }()

	_, _ = db.Set().Add("key", "a", "b", "c", "d", "e")

	first, err := db.Set().Scan("key", 0, "*", 2)
	be.Err(t, err, nil)
	be.Equal(t, first.Items, []core.Value{core.Value("a"), core.Value("b")})

	raw := openRaw(t, path)
	var key, pattern string
	var pos, pages, failures, done int
	err = raw.QueryRow(`select key, pattern, pos, pages, failures, done
		from vset_snap order by id desc limit 1`).
		Scan(&key, &pattern, &pos, &pages, &failures, &done)
	be.Err(t, err, nil)
	be.Equal(t, key, "key")
	be.Equal(t, pattern, "*")
	be.Equal(t, pos, 2)
	be.Equal(t, pages, 1)
	be.Equal(t, failures, 0)
	be.Equal(t, done, 0)

	// The same state is available through the repository API,
	// without a raw SQL connection.
	st, err := db.Set().ScanState("key")
	be.Err(t, err, nil)
	be.Equal(t, st.Pos, 2)
	be.Equal(t, st.Pages, 1)
	be.Equal(t, st.Failures, 0)
	be.Equal(t, st.Done, false)

	// A retry of the same cursor does not move the position.
	_, err = db.Set().Scan("key", first.Cursor, "*", 2)
	be.Err(t, err, nil)
	err = raw.QueryRow(`select pos from vset_snap order by id desc limit 1`).Scan(&pos)
	be.Err(t, err, nil)
	be.Equal(t, pos, 4)

	// Finishing the scan marks it done.
	cursor := first.Cursor
	for i := 0; i < 10; i++ {
		out, err := db.Set().Scan("key", cursor, "*", 2)
		be.Err(t, err, nil)
		cursor = out.Cursor
		if cursor == 0 {
			break
		}
	}
	be.Equal(t, cursor, 0)
	err = raw.QueryRow(`select pos, done from vset_snap order by id desc limit 1`).Scan(&pos, &done)
	be.Err(t, err, nil)
	be.Equal(t, pos, 5)
	be.Equal(t, done, 1)

	st, err = db.Set().ScanState("key")
	be.Err(t, err, nil)
	be.Equal(t, st.Pos, 5)
	be.Equal(t, st.Done, true)

	// The snapshot members are persisted as well.
	var frozen int
	err = raw.QueryRow(`select count(*) from vset_snap_item`).Scan(&frozen)
	be.Err(t, err, nil)
	be.Equal(t, frozen, 5)
}

// TestScanSnapshotMissingState checks that a scan whose snapshot was
// removed by maintenance continues without repeating returned members.
func TestScanSnapshotMissingState(t *testing.T) {
	path := t.TempDir() + "/redka.db"
	db, err := redka.Open(path, nil)
	be.Err(t, err, nil)
	defer func() { _ = db.Close() }()

	_, _ = db.Set().Add("key", "a", "b", "c", "d")

	first, err := db.Set().Scan("key", 0, "*", 2)
	be.Err(t, err, nil)

	raw := openRaw(t, path)

	// Simulate maintenance removing the snapshot from under the scan.
	_, err = raw.Exec(`delete from rset_snap_item`)
	be.Err(t, err, nil)
	_, err = raw.Exec(`delete from rset_snap`)
	be.Err(t, err, nil)

	// The stale cursor neither fails the caller nor rewinds the scan:
	// a fresh snapshot is taken and the scan continues past the members
	// that were already returned.
	out, err := db.Set().Scan("key", first.Cursor, "*", 2)
	be.Err(t, err, nil)
	be.Equal(t, len(out.Items), 2)
	be.Equal(t, out.Items[0].String(), "c")
	be.Equal(t, out.Items[1].String(), "d")

	// The independent read still sees the full current set.
	items, err := db.Set().Items("key")
	be.Err(t, err, nil)
	be.Equal(t, len(items), 4)
}

// TestScanSnapshotFailureState checks that a failed page read is recorded,
// does not advance the scan position, and that a later retry succeeds.
func TestScanSnapshotFailureState(t *testing.T) {
	path := t.TempDir() + "/redka.db"
	db, err := redka.Open(path, nil)
	be.Err(t, err, nil)
	defer func() { _ = db.Close() }()

	_, _ = db.Set().Add("key", "a", "b", "c", "d", "e")

	first, err := db.Set().Scan("key", 0, "*", 2)
	be.Err(t, err, nil)
	be.Equal(t, first.Items, []core.Value{core.Value("a"), core.Value("b")})

	raw := openRaw(t, path)

	// Make the snapshot members temporarily unreadable, simulating
	// a transient failure while reading the next page.
	_, err = raw.Exec(`alter table rset_snap_item rename to rset_snap_item_bak`)
	be.Err(t, err, nil)

	_, err = db.Set().Scan("key", first.Cursor, "*", 2)
	be.True(t, err != nil)

	// The failure is recorded and the position has not moved.
	var pos, pages, failures int
	err = raw.QueryRow(`select pos, pages, failures from vset_snap order by id desc limit 1`).
		Scan(&pos, &pages, &failures)
	be.Err(t, err, nil)
	be.Equal(t, pos, 2)
	be.Equal(t, pages, 1)
	be.Equal(t, failures, 1)

	st, err := db.Set().ScanState("key")
	be.Err(t, err, nil)
	be.Equal(t, st.Pos, 2)
	be.Equal(t, st.Failures, 1)

	// Restore the snapshot members; the same cursor now succeeds
	// and continues right after the members already returned.
	_, err = raw.Exec(`alter table rset_snap_item_bak rename to rset_snap_item`)
	be.Err(t, err, nil)

	for range 2 {
		out, err := db.Set().Scan("key", first.Cursor, "*", 2)
		be.Err(t, err, nil)
		be.Equal(t, out.Items, []core.Value{core.Value("c"), core.Value("d")})
	}

	// An independent read is unaffected by the failed scan and still
	// sees the full current set.
	items, err := db.Set().Items("key")
	be.Err(t, err, nil)
	be.Equal(t, len(items), 5)
}
