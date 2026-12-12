package redka_test

import (
	"database/sql"
	"errors"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"

	"github.com/nalgeon/be"
	"github.com/nalgeon/redka"
	"github.com/nalgeon/redka/internal/core"
	"github.com/nalgeon/redka/internal/testx"
)

// mustLen calls Len on a repository and fails the test on error.
func mustLen(t *testing.T, l interface{ Len(string) (int, error) }, key string) int {
	t.Helper()
	n, err := l.Len(key)
	be.Err(t, err, nil)
	return n
}

// rawCount returns the number of physical rkey rows matching the key,
// including expired ones that must be invisible through the public API.
// It verifies behavior through SQL rather than any in-process state.
func rawCount(t *testing.T, key string) int {
	t.Helper()
	raw, err := sql.Open("sqlite3", "file:/redka.db?vfs=memdb")
	be.Err(t, err, nil)
	defer func() { _ = raw.Close() }()
	var n int
	err = raw.QueryRow("select count(*) from rkey where key = ?", key).Scan(&n)
	be.Err(t, err, nil)
	return n
}

// rawLen returns the stored len metadata of a physical key row,
// including expired ones. Returns -1 when the row no longer exists.
func rawLen(t *testing.T, key string) int {
	t.Helper()
	raw, err := sql.Open("sqlite3", "file:/redka.db?vfs=memdb")
	be.Err(t, err, nil)
	defer func() { _ = raw.Close() }()
	var n sql.NullInt64
	err = raw.QueryRow("select len from rkey where key = ?", key).Scan(&n)
	if errors.Is(err, sql.ErrNoRows) {
		return -1
	}
	be.Err(t, err, nil)
	return int(n.Int64)
}

// expireNow forces the key to expire in the past without going through
// the public write paths, simulating a TTL that has just elapsed.
func expireNow(t *testing.T, key string) {
	t.Helper()
	raw, err := sql.Open("sqlite3", "file:/redka.db?vfs=memdb")
	be.Err(t, err, nil)
	defer func() { _ = raw.Close() }()
	past := time.Now().Add(-time.Minute).UnixMilli()
	_, err = raw.Exec("update rkey set etime = ? where key = ?", past, key)
	be.Err(t, err, nil)
}

// TestLifecycle_StringOverwriteExpired verifies that rewriting an expired
// string produces a fresh entry with the new expiration time and value.
func TestLifecycle_StringOverwriteExpired(t *testing.T) {
	db := testx.OpenDB(t)

	// A short-lived token expires and becomes invisible to ordinary reads.
	err := db.Str().SetExpire("token", "old", 1*time.Millisecond)
	be.Err(t, err, nil)
	time.Sleep(3 * time.Millisecond)

	_, err = db.Str().Get("token")
	be.Equal(t, err, core.ErrNotFound)
	exists, err := db.Key().Exists("token")
	be.Err(t, err, nil)
	be.Equal(t, exists, false)
	// The dead row still physically exists before the rewrite.
	be.Equal(t, rawCount(t, "token"), 1)

	// Rewriting with a new TTL must use the new expiration time only.
	err = db.Str().SetExpire("token", "new", time.Minute)
	be.Err(t, err, nil)

	val, err := db.Str().Get("token")
	be.Err(t, err, nil)
	be.Equal(t, val.String(), "new")

	key, err := db.Key().Get("token")
	be.Err(t, err, nil)
	be.Equal(t, key.Version, 1)
	if key.ETime == nil {
		t.Fatal("want expiration time on the new value, got nil")
	}
	if *key.ETime <= time.Now().UnixMilli() {
		t.Fatal("new value must carry its own future expiration time")
	}

	// Repeated reads within the live window must never see a state inversion.
	for i := 0; i < 5; i++ {
		v, err := db.Str().Get("token")
		be.Err(t, err, nil)
		be.Equal(t, v.String(), "new")
	}
}

// TestLifecycle_StringNoTTLRemovesDeadRow ensures an expired row is removed
// rather than revived when overwritten without a TTL.
func TestLifecycle_StringNoTTLRemovesDeadRow(t *testing.T) {
	db := testx.OpenDB(t)

	_ = db.Str().SetExpire("token", "old", 1*time.Millisecond)
	time.Sleep(3 * time.Millisecond)
	expireNow(t, "token")

	err := db.Str().Set("token", "new")
	be.Err(t, err, nil)

	// Exactly one physical row: the old one was deleted, not updated.
	be.Equal(t, rawCount(t, "token"), 1)
	key, err := db.Key().Get("token")
	be.Err(t, err, nil)
	be.Equal(t, key.ETime, (*int64)(nil))
	be.Equal(t, key.Version, 1)
}

// TestLifecycle_KeepTTLCannotResurrect verifies that a write which keeps
// the TTL still treats an expired key as gone and creates a fresh entry.
func TestLifecycle_KeepTTLCannotResurrect(t *testing.T) {
	db := testx.OpenDB(t)

	_ = db.Str().SetExpire("token", "old", 1*time.Millisecond)
	time.Sleep(3 * time.Millisecond)
	expireNow(t, "token")

	out, err := db.Str().SetWith("token", "new").KeepTTL().Run()
	be.Err(t, err, nil)
	be.Equal(t, out.Created, true)
	be.Equal(t, out.Updated, false)

	key, err := db.Key().Get("token")
	be.Err(t, err, nil)
	be.Equal(t, key.Version, 1)
	// No live TTL remains, so the new key does not inherit the dead etime.
	be.Equal(t, key.ETime, (*int64)(nil))
}

// TestLifecycle_IncrOnExpired verifies counter operations start from zero
// instead of mutating a dead row that still carries its old etime.
func TestLifecycle_IncrOnExpired(t *testing.T) {
	db := testx.OpenDB(t)

	_ = db.Str().SetExpire("counter", 41, 1*time.Millisecond)
	time.Sleep(3 * time.Millisecond)
	expireNow(t, "counter")

	val, err := db.Str().Incr("counter", 1)
	be.Err(t, err, nil)
	be.Equal(t, val, 1)

	key, err := db.Key().Get("counter")
	be.Err(t, err, nil)
	be.Equal(t, key.Version, 1)
	be.Equal(t, key.ETime, (*int64)(nil))
}

// TestLifecycle_DeletePurgesExpired verifies the ordinary delete entry
// point keeps its visible-key semantics but also removes dead rows.
func TestLifecycle_DeletePurgesExpired(t *testing.T) {
	t.Run("expired key is not counted", func(t *testing.T) {
		db := testx.OpenDB(t)

		_ = db.Str().SetExpire("dead", "x", 1*time.Millisecond)
		time.Sleep(3 * time.Millisecond)
		expireNow(t, "dead")

		n, err := db.Key().Delete("dead")
		be.Err(t, err, nil)
		be.Equal(t, n, 0) // expired keys were already invisible
		be.Equal(t, rawCount(t, "dead"), 0)

		// The dead entry cannot reappear through enumeration.
		keys, err := db.Key().Keys("*")
		be.Err(t, err, nil)
		be.Equal(t, len(keys), 0)
	})

	t.Run("live and expired mixed", func(t *testing.T) {
		db := testx.OpenDB(t)

		_ = db.Str().Set("live", "x")
		_ = db.Str().SetExpire("dead", "y", 1*time.Millisecond)
		time.Sleep(3 * time.Millisecond)
		expireNow(t, "dead")

		n, err := db.Key().Delete("live", "dead", "missing")
		be.Err(t, err, nil)
		be.Equal(t, n, 1)
		be.Equal(t, rawCount(t, "live"), 0)
		be.Equal(t, rawCount(t, "dead"), 0)
	})
}

// TestLifecycle_ExpiredNeverEnumerated verifies every enumeration entry
// point shares the same visibility lifecycle as ordinary reads.
func TestLifecycle_ExpiredNeverEnumerated(t *testing.T) {
	db := testx.OpenDB(t)

	_ = db.Str().Set("live1", "a")
	_ = db.Str().SetExpire("dead1", "b", 1*time.Millisecond)
	_ = db.Str().SetExpire("dead2", "c", 1*time.Millisecond)
	time.Sleep(3 * time.Millisecond)
	expireNow(t, "dead1")
	expireNow(t, "dead2")

	// Count / Exists
	count, err := db.Key().Count("live1", "dead1", "dead2")
	be.Err(t, err, nil)
	be.Equal(t, count, 1)

	// Keys
	keys, err := db.Key().Keys("*")
	be.Err(t, err, nil)
	be.Equal(t, len(keys), 1)
	be.Equal(t, keys[0].Key, "live1")

	// Scan
	scan, err := db.Key().Scan(0, "*", redka.TypeAny, 100)
	be.Err(t, err, nil)
	be.Equal(t, len(scan.Keys), 1)

	// Scanner
	var scanned []string
	err = db.View(func(tx *redka.Tx) error {
		sc := tx.Key().Scanner("*", redka.TypeAny, 10)
		for sc.Scan() {
			scanned = append(scanned, sc.Key().Key)
		}
		return sc.Err()
	})
	be.Err(t, err, nil)
	be.Equal(t, scanned, []string{"live1"})

	// Random never returns a dead key.
	for i := 0; i < 10; i++ {
		k, err := db.Key().Random()
		be.Err(t, err, nil)
		be.Equal(t, k.Key, "live1")
	}
}

// TestLifecycle_HashOverwriteExpired verifies stale hash fields and the
// stale len do not resurrect when writing to an expired hash.
func TestLifecycle_HashOverwriteExpired(t *testing.T) {
	db := testx.OpenDB(t)

	_, err := db.Hash().Set("h", "old-field", "old-value")
	be.Err(t, err, nil)
	_, err = db.Hash().Set("h", "other", "value")
	be.Err(t, err, nil)
	be.Err(t, db.Key().Expire("h", 1*time.Millisecond), nil)
	time.Sleep(3 * time.Millisecond)
	expireNow(t, "h")

	created, err := db.Hash().Set("h", "new-field", "new-value")
	be.Err(t, err, nil)
	be.Equal(t, created, true)

	items, err := db.Hash().Items("h")
	be.Err(t, err, nil)
	be.Equal(t, len(items), 1)
	v, ok := items["new-field"]
	be.Equal(t, ok, true)
	be.Equal(t, v.String(), "new-value")

	// Stale fields are physically gone and len is computed from scratch.
	be.Equal(t, rawLen(t, "h"), 1)
	be.Equal(t, mustLen(t, db.Hash(), "h"), 1)
}

// TestLifecycle_ListOverwriteExpired verifies an expired list starts empty.
func TestLifecycle_ListOverwriteExpired(t *testing.T) {
	db := testx.OpenDB(t)

	_, err := db.List().PushBack("q", "old1")
	be.Err(t, err, nil)
	_, err = db.List().PushBack("q", "old2")
	be.Err(t, err, nil)
	be.Err(t, db.Key().Expire("q", 1*time.Millisecond), nil)
	time.Sleep(3 * time.Millisecond)
	expireNow(t, "q")

	n, err := db.List().PushBack("q", "new")
	be.Err(t, err, nil)
	be.Equal(t, n, 1)

	items, err := db.List().Range("q", 0, -1)
	be.Err(t, err, nil)
	be.Equal(t, len(items), 1)
	be.Equal(t, items[0].String(), "new")
	be.Equal(t, mustLen(t, db.List(), "q"), 1)
}

// TestLifecycle_SetOverwriteExpired verifies stale set members are removed.
func TestLifecycle_SetOverwriteExpired(t *testing.T) {
	db := testx.OpenDB(t)

	_, err := db.Set().Add("s", "old1", "old2", "old3")
	be.Err(t, err, nil)
	be.Err(t, db.Key().Expire("s", 1*time.Millisecond), nil)
	time.Sleep(3 * time.Millisecond)
	expireNow(t, "s")

	n, err := db.Set().Add("s", "new1", "new2")
	be.Err(t, err, nil)
	be.Equal(t, n, 2)

	items, err := db.Set().Items("s")
	be.Err(t, err, nil)
	be.Equal(t, len(items), 2)
	be.Equal(t, mustLen(t, db.Set(), "s"), 2)
}

// TestLifecycle_ZSetOverwriteExpired verifies stale sorted-set members
// and scores are removed on rewrite.
func TestLifecycle_ZSetOverwriteExpired(t *testing.T) {
	db := testx.OpenDB(t)

	_, err := db.ZSet().Add("z", "old1", 1.0)
	be.Err(t, err, nil)
	_, err = db.ZSet().Add("z", "old2", 2.0)
	be.Err(t, err, nil)
	be.Err(t, db.Key().Expire("z", 1*time.Millisecond), nil)
	time.Sleep(3 * time.Millisecond)
	expireNow(t, "z")

	created, err := db.ZSet().Add("z", "new", 9.0)
	be.Err(t, err, nil)
	be.Equal(t, created, true)

	items, err := db.ZSet().Range("z", 0, 0)
	be.Err(t, err, nil)
	be.Equal(t, len(items), 1)
	be.Equal(t, items[0].Elem.String(), "new")
	be.Equal(t, items[0].Score, 9.0)
	be.Equal(t, mustLen(t, db.ZSet(), "z"), 1)
}

// TestLifecycle_CrossTypeOverwriteExpired verifies an expired key frees its
// name for a value of any type, and the old type's rows do not linger.
func TestLifecycle_CrossTypeOverwriteExpired(t *testing.T) {
	db := testx.OpenDB(t)

	be.Err(t, db.Str().SetExpire("mix", "str", 1*time.Millisecond), nil)
	time.Sleep(3 * time.Millisecond)
	expireNow(t, "mix")
	be.Equal(t, rawCount(t, "mix"), 1)

	created, err := db.Hash().Set("mix", "f", "v")
	be.Err(t, err, nil)
	be.Equal(t, created, true)
	// The old string row is purged and exactly one hash row remains.
	be.Equal(t, rawCount(t, "mix"), 1)
	be.Equal(t, rawLen(t, "mix"), 1)

	// Reading via the old type yields nothing; the new type works.
	_, err = db.Str().Get("mix")
	be.Equal(t, err, core.ErrNotFound)
	v, err := db.Hash().Get("mix", "f")
	be.Err(t, err, nil)
	be.Equal(t, v.String(), "v")
}

// TestLifecycle_RenameOverExpiredTarget verifies renaming over an expired
// target key replaces it instead of colliding with its dead row.
func TestLifecycle_RenameOverExpiredTarget(t *testing.T) {
	t.Run("rename", func(t *testing.T) {
		db := testx.OpenDB(t)

		_ = db.Str().Set("src", "alive")
		_ = db.Str().SetExpire("dst", "dead", 1*time.Millisecond)
		time.Sleep(3 * time.Millisecond)
		expireNow(t, "dst")

		err := db.Key().Rename("src", "dst")
		be.Err(t, err, nil)

		exists, _ := db.Key().Exists("src")
		be.Equal(t, exists, false)
		val, err := db.Str().Get("dst")
		be.Err(t, err, nil)
		be.Equal(t, val.String(), "alive")
		be.Equal(t, rawCount(t, "dst"), 1)
		be.Equal(t, rawCount(t, "src"), 0)
	})

	t.Run("rename not exists", func(t *testing.T) {
		db := testx.OpenDB(t)

		_ = db.Str().Set("src", "alive")
		_ = db.Str().SetExpire("dst", "dead", 1*time.Millisecond)
		time.Sleep(3 * time.Millisecond)
		expireNow(t, "dst")

		ok, err := db.Key().RenameNotExists("src", "dst")
		be.Err(t, err, nil)
		be.Equal(t, ok, true)

		val, err := db.Str().Get("dst")
		be.Err(t, err, nil)
		be.Equal(t, val.String(), "alive")
	})
}

// TestLifecycle_DeleteExpiredStillWorks verifies the background janitor
// entry point keeps removing expired rows durably.
func TestLifecycle_DeleteExpiredStillWorks(t *testing.T) {
	db := testx.OpenDB(t)

	_ = db.Str().SetExpire("a", "1", 1*time.Millisecond)
	_ = db.Str().SetExpire("b", "2", 1*time.Millisecond)
	time.Sleep(3 * time.Millisecond)

	n, err := db.Key().DeleteExpired(0)
	be.Err(t, err, nil)
	be.Equal(t, n, 2)
	be.Equal(t, rawCount(t, "a"), 0)
	be.Equal(t, rawCount(t, "b"), 0)

	keys, err := db.Key().Keys("*")
	be.Err(t, err, nil)
	be.Equal(t, len(keys), 0)
}

// TestLifecycle_FailedWriteRollsBack verifies a transaction that purges an
// expired row and then fails leaves no half-deleted state: the expired row
// stays untouched and subsequent reads remain stable.
func TestLifecycle_FailedWriteRollsBack(t *testing.T) {
	db := testx.OpenDB(t)

	_ = db.Str().SetExpire("token", "old", 1*time.Millisecond)
	time.Sleep(3 * time.Millisecond)
	expireNow(t, "token")

	// The purge and the write both execute inside one transaction,
	// which is then rolled back. The purge must roll back as well.
	errRollback := errors.New("rollback")
	err := db.Update(func(tx *redka.Tx) error {
		if err := tx.Str().Set("token", "would-be-new"); err != nil {
			return err
		}
		return errRollback
	})
	be.Equal(t, err, errRollback)

	// The expired row is still present and consistently invisible:
	// reads do not flip between "exists" and "not found".
	be.Equal(t, rawCount(t, "token"), 1)
	for i := 0; i < 5; i++ {
		_, err := db.Str().Get("token")
		be.Equal(t, err, core.ErrNotFound)
		exists, err := db.Key().Exists("token")
		be.Err(t, err, nil)
		be.Equal(t, exists, false)
	}

	// A later valid write still performs the full fresh lifecycle.
	be.Err(t, db.Str().Set("token", "new"), nil)
	val, err := db.Str().Get("token")
	be.Err(t, err, nil)
	be.Equal(t, val.String(), "new")
	be.Equal(t, rawCount(t, "token"), 1)
}

// TestLifecycle_ExplicitRollbackStable verifies an explicit transaction
// rollback restores the pre-write state, including the expired purge.
func TestLifecycle_ExplicitRollbackStable(t *testing.T) {
	db := testx.OpenDB(t)

	_ = db.Str().Set("live", "v1")
	_ = db.Str().SetExpire("dead", "v2", 1*time.Millisecond)
	time.Sleep(3 * time.Millisecond)
	expireNow(t, "dead")

	errRollback := errors.New("rollback")
	err := db.Update(func(tx *redka.Tx) error {
		if err := tx.Str().Set("live", "changed"); err != nil {
			return err
		}
		if err := tx.Str().Set("dead", "revived"); err != nil {
			return err
		}
		return errRollback
	})
	be.Equal(t, err, errRollback)

	// The live key keeps its old value.
	v, err := db.Str().Get("live")
	be.Err(t, err, nil)
	be.Equal(t, v.String(), "v1")

	// The expired key was not resurrected nor physically purged.
	_, err = db.Str().Get("dead")
	be.Equal(t, err, core.ErrNotFound)
	be.Equal(t, rawCount(t, "dead"), 1)
}

// TestLifecycle_LiveKeyUnaffected verifies the purge gate is a no-op for
// live and non-expiring keys, whose update lifecycle is unchanged.
func TestLifecycle_LiveKeyUnaffected(t *testing.T) {
	db := testx.OpenDB(t)

	_ = db.Str().Set("persistent", "a")
	be.Err(t, db.Str().Set("persistent", "b"), nil)
	key, err := db.Key().Get("persistent")
	be.Err(t, err, nil)
	be.Equal(t, key.Version, 2)
	be.Equal(t, key.ETime, (*int64)(nil))
	be.Equal(t, rawCount(t, "persistent"), 1)

	_ = db.Str().SetExpire("ttl", "a", time.Minute)
	be.Err(t, db.Str().SetExpire("ttl", "b", time.Minute), nil)
	key, err = db.Key().Get("ttl")
	be.Err(t, err, nil)
	be.Equal(t, key.Version, 2)
	if key.ETime == nil {
		t.Fatal("live TTL must be preserved on overwrite")
	}
}
