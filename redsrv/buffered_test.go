package redsrv

import (
	"testing"

	"github.com/nalgeon/redka/internal/testx"
	"github.com/nalgeon/redka/redsrv/internal/redis"
	"github.com/tidwall/redcon"
)

// execMulti runs a sequence of commands through the full handler chain
// inside a MULTI/EXEC transaction on the given connection. It returns
// every reply written to the connection.
func execMulti(t *testing.T, mux redcon.HandlerFunc, conn redcon.Conn, cmds ...[]string) []string {
	t.Helper()
	fc := conn.(*fakeConn)
	serve := func(raw ...string) {
		args := make([][]byte, len(raw))
		for i, a := range raw {
			args[i] = []byte(a)
		}
		mux.ServeRESP(conn, redcon.Command{Args: args})
	}
	serve("MULTI")
	for _, c := range cmds {
		serve(c...)
	}
	before := len(fc.parts)
	serve("EXEC")
	return fc.parts[before:]
}

// TestMultiCommit verifies that a successful transaction sends exactly
// one array containing every command reply.
func TestMultiCommit(t *testing.T) {
	db := testx.OpenDB(t)
	mux := createHandlers(db)
	conn := new(fakeConn)

	replies := execMulti(t, mux, conn,
		[]string{"SET", "a", "1"}, []string{"SET", "b", "2"}, []string{"GET", "a"},
	)
	// Array header followed by the buffered replies of the three commands.
	want := []string{"3", "+OK\r\n", "+OK\r\n", "$1\r\n1\r\n"}
	if !equalStrings(replies, want) {
		t.Fatalf("want %q, got %q", want, replies)
	}
}

// TestMultiRollback verifies that a failing command rolls the whole
// transaction back and the client receives a single error reply instead
// of a truncated array, leaving the connection usable.
func TestMultiRollback(t *testing.T) {
	db := testx.OpenDB(t)
	// Seed a hash, so SET on the same key fails with a key type error.
	_, err := db.Hash().Set("k", "f", "v")
	if err != nil {
		t.Fatal(err)
	}

	mux := createHandlers(db)
	conn := new(fakeConn)

	replies := execMulti(t, mux, conn,
		[]string{"SET", "a", "1"}, []string{"SET", "k", "x"}, []string{"SET", "b", "2"},
	)

	// The reply must be the single WRONGTYPE error, not an array.
	want := []string{redis.ErrWrongType.Error() + " (set)"}
	if !equalStrings(replies, want) {
		t.Fatalf("want %q, got %q", want, replies)
	}

	// Nothing from the rolled-back transaction was committed.
	exist, err := db.Key().Count("a", "b")
	if err != nil {
		t.Fatal(err)
	}
	if exist != 0 {
		t.Fatalf("rolled-back keys must not exist, count=%d", exist)
	}

	// The original hash value is intact.
	val, err := db.Hash().Get("k", "f")
	if err != nil || val.String() != "v" {
		t.Fatalf("hash value changed: val=%v err=%v", val, err)
	}

	// The connection stays usable for further commands.
	conn.parts = nil
	mux.ServeRESP(conn, redcon.Command{
		Args: [][]byte{[]byte("PING")},
	})
	if conn.out() != "PONG" {
		t.Fatalf("connection unusable after rollback: %q", conn.out())
	}
}

// TestMultiDiscard verifies that DISCARD clears queued commands
// without executing them.
func TestMultiDiscard(t *testing.T) {
	db := testx.OpenDB(t)
	mux := createHandlers(db)
	conn := new(fakeConn)

	serve := func(raw ...string) {
		args := make([][]byte, len(raw))
		for i, a := range raw {
			args[i] = []byte(a)
		}
		mux.ServeRESP(conn, redcon.Command{Args: args})
	}
	serve("MULTI")
	serve("SET", "a", "1")
	serve("DISCARD")

	exist, err := db.Key().Count("a")
	if err != nil {
		t.Fatal(err)
	}
	if exist != 0 {
		t.Fatalf("discarded command must not be committed, count=%d", exist)
	}
	if conn.out() != "OK,QUEUED,OK" {
		t.Fatalf("unexpected replies: %q", conn.out())
	}
}

// TestParseErrorName verifies that parse errors carry the actual
// command name instead of an empty one.
func TestParseErrorName(t *testing.T) {
	db := testx.OpenDB(t)
	mux := createHandlers(db)
	conn := new(fakeConn)
	mux.ServeRESP(conn, redcon.Command{
		Args: [][]byte{[]byte("SETEX"), []byte("k"), []byte("0"), []byte("v")},
	})
	want := redis.ErrInvalidExpireTime.Error() + " (setex)"
	if conn.out() != want {
		t.Fatalf("want %q, got %q", want, conn.out())
	}
}

// equalStrings reports whether two string slices are equal.
func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
