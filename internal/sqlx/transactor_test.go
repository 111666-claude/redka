package sqlx

import (
	"errors"
	"fmt"
	"testing"

	"github.com/nalgeon/redka/internal/core"
)

func TestIsReadOnlyError(t *testing.T) {
	tests := []struct {
		name    string
		dialect Dialect
		message string
		want    bool
	}{
		{"sqlite readonly", DialectSqlite, "attempt to write a readonly database", true},
		{"sqlite read-only", DialectSqlite, "attempt to write a read-only database", true},
		{"sqlite busy", DialectSqlite, "database is locked", false},
		{"postgres ro tx", DialectPostgres,
			"pq: cannot execute INSERT in a read-only transaction", true},
		{"postgres other", DialectPostgres, "pq: relation \"rkey\" does not exist", false},
		{"unknown dialect", DialectUnknown, "attempt to write a readonly database", false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			db := &DB{Dialect: test.dialect}
			err := fmt.Errorf("driver: %s", test.message)
			got := isReadOnlyError(db, err)
			if got != test.want {
				t.Fatalf("want %v, got %v", test.want, got)
			}
		})
	}
}

func TestReadOnlyErrorWrapping(t *testing.T) {
	cause := errors.New("attempt to write a readonly database")
	wrapped := &readOnlyError{cause: cause}

	// The original engine message is preserved verbatim.
	if wrapped.Error() != cause.Error() {
		t.Fatalf("error message changed: %q", wrapped.Error())
	}

	// It is mappable to the domain sentinel with errors.Is.
	if !errors.Is(wrapped, core.ErrReadOnly) {
		t.Fatal("errors.Is must match core.ErrReadOnly")
	}

	// The original driver error stays reachable too.
	if !errors.Is(wrapped, cause) {
		t.Fatal("errors.Is must match the original driver error")
	}
}

func TestWrapError(t *testing.T) {
	db := &DB{Dialect: DialectSqlite}
	tr := &Transactor[struct{}]{db: db}

	t.Run("nil stays nil", func(t *testing.T) {
		if err := tr.wrapError(nil, true); err != nil {
			t.Fatalf("want nil, got %v", err)
		}
	})

	t.Run("readonly write is mapped", func(t *testing.T) {
		err := tr.wrapError(errors.New("attempt to write a readonly database"), true)
		if !errors.Is(err, core.ErrReadOnly) {
			t.Fatalf("want core.ErrReadOnly, got %v", err)
		}
	})

	t.Run("readonly view error is not mapped", func(t *testing.T) {
		original := errors.New("attempt to write a readonly database")
		err := tr.wrapError(original, false)
		if !errors.Is(err, original) {
			t.Fatalf("read path must return the original error, got %v", err)
		}
	})

	t.Run("other errors pass through", func(t *testing.T) {
		original := errors.New("no such table: rkey")
		err := tr.wrapError(original, true)
		if !errors.Is(err, original) {
			t.Fatalf("want the original error, got %v", err)
		}
	})
}
