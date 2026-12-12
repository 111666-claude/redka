package rset_test

import (
	"slices"
	"testing"

	"github.com/nalgeon/be"
	"github.com/nalgeon/redka"
	"github.com/nalgeon/redka/internal/core"
	"github.com/nalgeon/redka/internal/rset"
)

// collectPages reads the set page by page, calling between for each
// page boundary. Returns the members in scan order.
func collectPages(t *testing.T, set *rset.DB, key, pattern string, count int,
	between func(page int)) []core.Value {
	t.Helper()
	var items []core.Value
	cursor := 0
	for page := 0; ; page++ {
		if between != nil {
			between(page)
		}
		out, err := set.Scan(key, cursor, pattern, count)
		be.Err(t, err, nil)
		items = append(items, out.Items...)
		cursor = out.Cursor
		if cursor == 0 {
			return items
		}
	}
}

// sorted returns a sorted copy of the values.
func sorted(items []core.Value) []core.Value {
	cp := slices.Clone(items)
	slices.SortFunc(cp, func(a, b core.Value) int { return slices.Compare(a, b) })
	return cp
}

func TestScanSnapshot(t *testing.T) {
	t.Run("additions during scan do not leak in", func(t *testing.T) {
		_, set := getDB(t)
		_, _ = set.Add("key", "a", "b", "c", "d", "e")

		items := collectPages(t, set, "key", "*", 2, func(page int) {
			if page == 1 {
				_, _ = set.Add("key", "f", "g")
			}
		})

		// The scan sees the set as it was when it started: complete
		// and without the members added later.
		be.Equal(t, sorted(items), []core.Value{
			core.Value("a"), core.Value("b"), core.Value("c"),
			core.Value("d"), core.Value("e"),
		})
	})

	t.Run("deletions during scan do not skip members", func(t *testing.T) {
		_, set := getDB(t)
		_, _ = set.Add("key", "a", "b", "c", "d", "e")

		items := collectPages(t, set, "key", "*", 2, func(page int) {
			if page == 1 {
				_, _ = set.Delete("key", "a", "c")
			}
		})

		// Members already returned stay; members not yet returned
		// are still returned even though they were deleted.
		be.Equal(t, sorted(items), []core.Value{
			core.Value("a"), core.Value("b"), core.Value("c"),
			core.Value("d"), core.Value("e"),
		})
	})

	t.Run("deleted and re-added keeps snapshot order", func(t *testing.T) {
		_, set := getDB(t)
		_, _ = set.Add("key", "b", "a", "c")

		items := collectPages(t, set, "key", "*", 1, func(page int) {
			if page == 1 {
				// Re-adding moves the member to the end of the
				// underlying storage; the snapshot must not care.
				_, _ = set.Delete("key", "b")
				_, _ = set.Add("key", "b")
			}
		})

		be.Equal(t, items, []core.Value{
			core.Value("b"), core.Value("a"), core.Value("c"),
		})
	})

	t.Run("same snapshot read twice gives same order", func(t *testing.T) {
		_, set := getDB(t)
		_, _ = set.Add("key", "m11", "m12", "m21", "m22", "m31")

		first, err := set.Scan("key", 0, "*", 2)
		be.Err(t, err, nil)
		be.Equal(t, first.Items, []core.Value{core.Value("m11"), core.Value("m12")})

		// Adding and deleting between pages must not change the
		// answers for an already issued snapshot.
		second, err := set.Scan("key", first.Cursor, "*", 2)
		be.Err(t, err, nil)
		be.Equal(t, second.Items, []core.Value{core.Value("m21"), core.Value("m22")})

		_, _ = set.Add("key", "aaa", "zzz")
		_, _ = set.Delete("key", "m22")

		again, err := set.Scan("key", first.Cursor, "*", 2)
		be.Err(t, err, nil)
		be.Equal(t, again, second)
	})

	t.Run("retry after a change does not advance position", func(t *testing.T) {
		db, set := getDB(t)
		_, _ = set.Add("key", "a", "b", "c", "d", "e")

		first, err := set.Scan("key", 0, "*", 2)
		be.Err(t, err, nil)
		be.Equal(t, first.Items, []core.Value{core.Value("a"), core.Value("b")})

		// The set is rewritten between pages (as if the first attempt
		// of the next page failed and the caller retried later).
		_, _ = db.Key().Delete("key")
		_, _ = set.Add("key", "a", "b", "c", "d", "e")

		// Reading with the same cursor is repeatable and resumes right
		// after the members already returned.
		for range 2 {
			out, err := set.Scan("key", first.Cursor, "*", 2)
			be.Err(t, err, nil)
			be.Equal(t, out.Items, []core.Value{core.Value("c"), core.Value("d")})
		}

		// An independent read still sees the full current set.
		items, err := set.Items("key")
		be.Err(t, err, nil)
		be.Equal(t, sorted(items), []core.Value{
			core.Value("a"), core.Value("b"), core.Value("c"),
			core.Value("d"), core.Value("e"),
		})
	})

	t.Run("resume after close and reopen", func(t *testing.T) {
		// Snapshots live in the database, so a cursor survives
		// a closed connection.
		path := t.TempDir() + "/redka.db"
		db, err := redka.Open(path, nil)
		be.Err(t, err, nil)
		_, _ = db.Set().Add("key", "a", "b", "c", "d")

		first, err := db.Set().Scan("key", 0, "*", 2)
		be.Err(t, err, nil)
		be.Equal(t, first.Items, []core.Value{core.Value("a"), core.Value("b")})

		be.Err(t, db.Close(), nil)
		db, err = redka.Open(path, nil)
		be.Err(t, err, nil)
		defer func() { _ = db.Close() }()

		_, _ = db.Set().Add("key", "e")

		second, err := db.Set().Scan("key", first.Cursor, "*", 2)
		be.Err(t, err, nil)
		be.Equal(t, second.Items, []core.Value{core.Value("c"), core.Value("d")})

		third, err := db.Set().Scan("key", second.Cursor, "*", 2)
		be.Err(t, err, nil)
		be.Equal(t, third.Items, []core.Value(nil))
		be.Equal(t, third.Cursor, 0)
	})

	t.Run("scanner sees a stable set", func(t *testing.T) {
		_, set := getDB(t)
		_, _ = set.Add("key", "a", "b", "c", "d", "e")

		sc := set.Scanner("key", "*", 2)
		var items []core.Value
		for sc.Scan() {
			items = append(items, sc.Item())
			if len(items) == 2 {
				_, _ = set.Add("key", "f")
				_, _ = set.Delete("key", "c")
			}
		}
		be.Err(t, sc.Err(), nil)
		be.Equal(t, items, []core.Value{
			core.Value("a"), core.Value("b"), core.Value("c"),
			core.Value("d"), core.Value("e"),
		})
	})

	t.Run("plain reads still see the current set", func(t *testing.T) {
		_, set := getDB(t)
		_, _ = set.Add("key", "a", "b", "c")

		first, err := set.Scan("key", 0, "*", 2)
		be.Err(t, err, nil)
		be.Equal(t, first.Items, []core.Value{core.Value("a"), core.Value("b")})

		_, _ = set.Add("key", "d")
		_, _ = set.Delete("key", "a")

		// A new scan always starts from the current state.
		_, err = set.Scan("key", 0, "*", 2)
		be.Err(t, err, nil)
		slen, err := set.Len("key")
		be.Err(t, err, nil)
		be.Equal(t, slen, 3)
		items, err := set.Items("key")
		be.Err(t, err, nil)
		be.Equal(t, sorted(items), []core.Value{
			core.Value("b"), core.Value("c"), core.Value("d"),
		})
	})

	t.Run("pattern is applied to the snapshot", func(t *testing.T) {
		_, set := getDB(t)
		_, _ = set.Add("key", "m11", "m12", "x21", "m22")

		items := collectPages(t, set, "key", "m*", 1, func(page int) {
			if page == 1 {
				_, _ = set.Add("key", "m33", "x33")
			}
		})
		be.Equal(t, sorted(items), []core.Value{
			core.Value("m11"), core.Value("m12"), core.Value("m22"),
		})
	})

	t.Run("maintenance keeps scan semantics", func(t *testing.T) {
		// Adding, deleting, popping and moving members between pages
		// keeps the merge of all pages equal to one stable read.
		db, set := getDB(t)
		_, _ = set.Add("key", "a", "b", "c", "d", "e", "f")

		expected, err := set.Items("key")
		be.Err(t, err, nil)

		items := collectPages(t, set, "key", "*", 2, func(page int) {
			switch page {
			case 1:
				_, _ = set.Add("key", "g")
				_, _ = set.Delete("key", "b")
			case 2:
				_, _ = set.Pop("key")
				_ = db.Str().Set("other", "value")
			case 3:
				_ = set.Move("key", "dest", "c")
			}
		})
		be.Equal(t, sorted(items), sorted(expected))
	})

	t.Run("cursor from another set is ignored", func(t *testing.T) {
		_, set := getDB(t)
		_, _ = set.Add("key1", "a", "b", "c", "d")
		_, _ = set.Add("key2", "w", "x", "y", "z")

		first, err := set.Scan("key1", 0, "*", 2)
		be.Err(t, err, nil)

		// The cursor belongs to key1; asking key2 with it starts
		// a fresh scan of key2 rather than returning key1 members.
		out, err := set.Scan("key2", first.Cursor, "*", 2)
		be.Err(t, err, nil)
		be.Equal(t, out.Items, []core.Value{core.Value("w"), core.Value("x")})
	})

	t.Run("read-only database", func(t *testing.T) {
		path := t.TempDir() + "/redka.db"
		db, err := redka.Open(path, nil)
		be.Err(t, err, nil)
		_, _ = db.Set().Add("key", "a", "b", "c", "d")
		be.Err(t, db.Close(), nil)

		ro, err := redka.OpenRead(path, nil)
		be.Err(t, err, nil)
		defer func() { _ = ro.Close() }()

		// Read-only scans still paginate and terminate.
		items := collectPages(t, ro.Set(), "key", "*", 2, nil)
		be.Equal(t, items, []core.Value{
			core.Value("a"), core.Value("b"), core.Value("c"), core.Value("d"),
		})
	})
}

func TestScanLegacyCursor(t *testing.T) {
	t.Run("plain cursor still works", func(t *testing.T) {
		_, set := getDB(t)
		_, _ = set.Add("key", "a", "b", "c", "d")

		// A cursor that is not a snapshot cursor (like one saved by
		// an earlier version) is still understood.
		out, err := set.Scan("key", 1, "*", 2)
		be.Err(t, err, nil)
		be.Equal(t, out.Items, []core.Value{core.Value("b"), core.Value("c")})
	})
}
