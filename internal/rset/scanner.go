package rset

import "github.com/nalgeon/redka/internal/core"

// Scanner is the iterator for set items.
// Stops when there are no more items or an error occurs.
type Scanner struct {
	tx       *Tx
	fetch    func(cursor, count int) (ScanResult, error)
	key      string
	cursor   int
	pattern  string
	pageSize int
	index    int
	cur      core.Value
	items    []core.Value
	err      error
}

func newScanner(tx *Tx, key string, pattern string, pageSize int) *Scanner {
	if pageSize == 0 {
		pageSize = scanPageSize
	}
	return &Scanner{
		tx:       tx,
		key:      key,
		cursor:   0,
		pattern:  pattern,
		pageSize: pageSize,
		index:    0,
		items:    []core.Value{},
	}
}

// newSnapshotScanner creates a scanner that reads pages through the
// snapshot-backed fetch function, so later pages are not affected by
// changes made while the scan is in progress.
func newSnapshotScanner(key, pattern string, pageSize int,
	fetch func(cursor, count int) (ScanResult, error)) *Scanner {
	sc := newScanner(nil, key, pattern, pageSize)
	sc.fetch = fetch
	return sc
}

// Scan advances to the next item, fetching items from db as necessary.
// Returns false when there are no more items or an error occurs.
// Returns false if the key does not exist or is not a set.
func (sc *Scanner) Scan() bool {
	if sc.index >= len(sc.items) {
		// Fetch a new page of items.
		var out ScanResult
		var err error
		if sc.fetch != nil {
			out, err = sc.fetch(sc.cursor, sc.pageSize)
		} else {
			out, err = sc.tx.Scan(sc.key, sc.cursor, sc.pattern, sc.pageSize)
		}
		if err != nil {
			sc.err = err
			return false
		}
		sc.cursor = out.Cursor
		sc.items = out.Items
		sc.index = 0
		if len(sc.items) == 0 {
			return false
		}
	}
	// Advance to the next item from the current page.
	sc.cur = sc.items[sc.index]
	sc.index++
	return true
}

// Item returns the current set item.
func (sc *Scanner) Item() core.Value {
	return sc.cur
}

// Err returns the first error encountered during iteration.
func (sc *Scanner) Err() error {
	return sc.err
}
