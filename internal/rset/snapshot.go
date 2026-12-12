package rset

import (
	"database/sql"
	"errors"
	"time"

	"github.com/nalgeon/redka/internal/core"
)

// snapshotTTL is how long a scan snapshot is kept after it was created.
// Snapshots outlive interruptions and connection changes; expired
// snapshots are removed by the maintenance routine that runs
// when a new scan starts.
const snapshotTTL = 24 * time.Hour

// errSnapshotUnsupported is returned when a snapshot cannot be addressed
// (for example, the id does not fit into a cursor). The caller then
// falls back to the non-snapshot scan.
var errSnapshotUnsupported = errors.New("snapshot cursor unsupported")

// Cursors are opaque to the caller. Bit layout:
//
//	| marker | snapshot id | position |
//	| bit 62 | next 30     | low 32   |
//
// The marker distinguishes snapshot cursors from the plain
// rowid-based cursors used by earlier versions, so an old cursor
// still works. The snapshot id identifies the frozen set of members,
// the position identifies how many of them the caller has consumed.
const (
	snapCursorMarker = int64(1) << 62
	snapPosBits      = 32
	snapPosMask      = int64(1)<<snapPosBits - 1
	snapIDLimit      = int64(1) << (62 - snapPosBits)
)

// encodeCursor packs a snapshot id and a position into a cursor.
// Returns false if the values do not fit.
func encodeCursor(sid, pos int) (int, bool) {
	if sid <= 0 || int64(sid) >= snapIDLimit {
		return 0, false
	}
	if pos < 0 || int64(pos) > snapPosMask {
		return 0, false
	}
	c := snapCursorMarker | int64(sid)<<snapPosBits | int64(pos)
	if int64(int(c)) != c {
		// int is too narrow on 32-bit platforms to carry the cursor.
		return 0, false
	}
	return int(c), true
}

// snapshotCursorsSupported reports whether a snapshot cursor can be
// represented on this platform (it cannot on 32-bit builds).
func snapshotCursorsSupported() bool {
	_, ok := encodeCursor(1, 1)
	return ok
}

// decodeCursor unpacks a cursor into a snapshot id and a position.
// Returns false if the cursor is not a snapshot cursor (for example,
// a plain rowid-based cursor produced by an earlier version).
func decodeCursor(cursor int) (sid, pos int, ok bool) {
	x := int64(cursor)
	if x <= 0 || x&snapCursorMarker == 0 {
		return 0, 0, false
	}
	sid = int((x >> snapPosBits) & (snapIDLimit - 1))
	pos = int(x & snapPosMask)
	if sid <= 0 {
		return 0, 0, false
	}
	return sid, pos, true
}

// scanState describes how a resumed cursor relates to the stored snapshots.
type scanState int

const (
	scanResumed  scanState = iota // the snapshot exists and matches the key
	scanMissing                   // the snapshot no longer exists
	scanOtherKey                  // the snapshot belongs to another key
)

// startScan creates a snapshot of the set members matching pattern and
// returns a page starting at startPos. The snapshot reflects a single
// stable state of the set: members added or removed afterwards do not
// change the pages of this scan.
func (d *DB) startScan(key, pattern string, startPos, count int) (ScanResult, error) {
	like := d.dialect.GlobToLike(pattern)
	now := time.Now().UnixMilli()

	var res ScanResult
	var sid int
	err := d.update(func(tx *Tx) error {
		// Remove snapshots that are too old to be resumed.
		if err := tx.gcSnapshots(now - snapshotTTL.Milliseconds()); err != nil {
			return err
		}
		var err error
		sid, err = tx.insertSnapshot(key, like, now)
		if err != nil {
			return err
		}
		// Read the first page in the same transaction, so the snapshot
		// and the page reflect a single state of the set.
		res, err = tx.readPage(sid, startPos, count)
		return err
	})
	if err != nil {
		if sid != 0 && !errors.Is(err, errSnapshotUnsupported) {
			d.recordFailure(sid)
		}
		return ScanResult{}, err
	}
	return res, nil
}

// resumeScan reads the next page of an existing snapshot.
func (d *DB) resumeScan(key string, sid, pos, count int) (res ScanResult, state scanState, err error) {
	if d.readOnly {
		// Read-only databases can read snapshots created by another
		// connection, but cannot record progress.
		tx := NewTx(d.dialect, d.ro)
		res, state, err = tx.resumePage(key, sid, pos, count, true)
		return res, state, err
	}
	err = d.update(func(tx *Tx) error {
		res, state, err = tx.resumePage(key, sid, pos, count, false)
		return err
	})
	if err != nil {
		if !errors.Is(err, errSnapshotUnsupported) {
			d.recordFailure(sid)
		}
		return ScanResult{}, state, err
	}
	return res, state, nil
}

// resumePage looks up a snapshot and reads its next page in a transaction.
// If readOnly is true, the page is read without recording progress.
func (tx *Tx) resumePage(key string, sid, pos, count int, readOnly bool) (res ScanResult, state scanState, err error) {
	snapKey, err := tx.snapshotKey(sid)
	if err == sql.ErrNoRows {
		return ScanResult{}, scanMissing, nil
	}
	if err != nil {
		return ScanResult{}, scanMissing, err
	}
	// A cursor only makes sense for the snapshot of the same key.
	if snapKey != key {
		return ScanResult{}, scanOtherKey, nil
	}
	if readOnly {
		res, err = tx.snapshotPage(sid, pos, count)
	} else {
		res, err = tx.readPage(sid, pos, count)
	}
	if err != nil {
		return ScanResult{}, scanResumed, err
	}
	return res, scanResumed, nil
}

// snapshotKey returns the key a snapshot was taken for.
func (tx *Tx) snapshotKey(sid int) (string, error) {
	var key string
	err := tx.tx.QueryRow(tx.sql.snapGet, sid).Scan(&key)
	return key, err
}

// createSnapshot records the current set members matching pattern,
// numbering them in insertion order from 1.
func (d *DB) createSnapshot(key, pattern string) (int, error) {
	like := d.dialect.GlobToLike(pattern)
	now := time.Now().UnixMilli()

	var sid int
	err := d.update(func(tx *Tx) error {
		// Remove snapshots that are too old to be resumed.
		if err := tx.gcSnapshots(now - snapshotTTL.Milliseconds()); err != nil {
			return err
		}
		var err error
		sid, err = tx.insertSnapshot(key, like, now)
		return err
	})
	if err != nil {
		return 0, err
	}
	return sid, nil
}

// insertSnapshot writes the snapshot header and its frozen members.
func (tx *Tx) insertSnapshot(key, pattern string, now int64) (int, error) {
	var sid int
	if err := tx.tx.QueryRow(tx.sql.snapCreate, key, pattern, now).Scan(&sid); err != nil {
		return 0, err
	}
	_, err := tx.tx.Exec(tx.sql.snapCopy, sid, key, now, pattern)
	if err != nil {
		return 0, err
	}
	return sid, nil
}

// readPage reads a page from a snapshot and persists the scan progress
// in the same transaction. A read-only database records no progress.
func (d *DB) readPage(sid, pos, count int) (ScanResult, error) {
	if d.readOnly {
		tx := NewTx(d.dialect, d.ro)
		return tx.snapshotPage(sid, pos, count)
	}

	var res ScanResult
	err := d.update(func(tx *Tx) error {
		var err error
		res, err = tx.readPage(sid, pos, count)
		return err
	})
	return res, err
}

// readPage reads a page from a snapshot and advances the persisted
// progress in the same transaction. Progress only moves forward and only
// to a position that was actually served, so a retried or failed page
// never regresses it. The final (empty) page marks the scan as done.
func (tx *Tx) readPage(sid, pos, count int) (ScanResult, error) {
	res, err := tx.snapshotPage(sid, pos, count)
	if err != nil {
		return ScanResult{}, err
	}
	lastPos := pos
	if len(res.Items) > 0 {
		_, lastPos, _ = decodeCursor(res.Cursor)
	}
	if _, err := tx.tx.Exec(tx.sql.snapAdvance, lastPos, sid); err != nil {
		return ScanResult{}, err
	}
	if len(res.Items) == 0 {
		if _, err := tx.tx.Exec(tx.sql.snapDone, sid); err != nil {
			return ScanResult{}, err
		}
	}
	return res, nil
}

// snapshotPage returns up to count members positioned after pos.
// The returned cursor points to the last member in the page, so retrying
// the same cursor yields the same page: a failure never advances the
// caller's position. The first member of the snapshot has position 1,
// so pos = 0 starts from the beginning. Returns cursor 0 when there
// are no more members.
func (tx *Tx) snapshotPage(sid, pos, count int) (ScanResult, error) {
	rows, err := tx.tx.Query(tx.sql.snapPage, sid, pos, count)
	if err != nil {
		return ScanResult{}, err
	}
	defer func() { _ = rows.Close() }()

	var elems []core.Value
	lastPos := pos
	for rows.Next() {
		var rowPos int
		var val []byte
		if err := rows.Scan(&rowPos, &val); err != nil {
			return ScanResult{}, err
		}
		elems = append(elems, core.Value(val))
		lastPos = rowPos
	}
	if rows.Err() != nil {
		return ScanResult{}, rows.Err()
	}

	if len(elems) == 0 {
		return ScanResult{0, nil}, nil
	}
	cursor, ok := encodeCursor(sid, lastPos)
	if !ok {
		return ScanResult{}, errSnapshotUnsupported
	}
	return ScanResult{cursor, elems}, nil
}

// recordFailure increments the failure counter of a snapshot.
// Best-effort: an error here must not mask the original failure.
func (d *DB) recordFailure(sid int) {
	_ = d.update(func(tx *Tx) error {
		_, err := tx.tx.Exec(tx.sql.snapFail, sid)
		return err
	})
}

// gcSnapshots removes snapshots created before the given time.
func (tx *Tx) gcSnapshots(before int64) error {
	if _, err := tx.tx.Exec(tx.sql.snapGCItems, before); err != nil {
		return err
	}
	_, err := tx.tx.Exec(tx.sql.snapGC, before)
	return err
}

// ScanState describes the persisted state of the last paginated scan
// over a set. It can be used to check the scan progress and failure
// history without relying on in-process data.
type ScanState struct {
	Key      string // the set key the scan was started for
	Pattern  string // the pattern used during the scan
	Pos      int    // position of the last member returned
	Pages    int    // number of pages read
	Failures int    // number of failed page reads
	Done     bool   // whether the scan has finished
}

// ScanState returns the persisted state of the most recent scan over
// the key. Returns ErrNotFound if the key has never been scanned.
// The state is read from the database, so it is available across
// connections and processes.
func (d *DB) ScanState(key string) (ScanState, error) {
	tx := NewTx(d.dialect, d.ro)
	var st ScanState
	var done int
	err := tx.tx.QueryRow(tx.sql.snapStatus, key).Scan(
		&st.Key, &st.Pattern, &st.Pos, &st.Pages, &st.Failures, &done,
	)
	if err == sql.ErrNoRows {
		return ScanState{}, core.ErrNotFound
	}
	if err != nil {
		return ScanState{}, err
	}
	st.Done = done != 0
	return st, nil
}
