package redis

import (
	"errors"
	"fmt"
	"testing"

	"github.com/nalgeon/redka/internal/core"
)

func TestBaseCmdError(t *testing.T) {
	cmd := NewBaseCmd([][]byte{[]byte("SET"), []byte("k"), []byte("v")})

	tests := []struct {
		name string
		err  error
		want string
	}{
		{
			name: "not found",
			err:  core.ErrNotFound,
			want: ErrNotFound.Error() + " (set)",
		},
		{
			name: "key type",
			err:  core.ErrKeyType,
			want: ErrWrongType.Error() + " (set)",
		},
		{
			name: "wrapped key type",
			err:  fmt.Errorf("tx: %w", core.ErrKeyType),
			want: ErrWrongType.Error() + " (set)",
		},
		{
			name: "read only",
			err:  core.ErrReadOnly,
			want: ErrReadOnly.Error() + " (set)",
		},
		{
			name: "value type on integer command",
			err:  core.ErrValueType,
			want: ErrInvalidInt.Error() + " (set)",
		},
		{
			name: "other error passes through",
			err:  errors.New("boom"),
			want: "boom (set)",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := cmd.Error(test.err); got != test.want {
				t.Fatalf("want %q, got %q", test.want, got)
			}
		})
	}
}

func TestBaseCmdErrorFloatCommands(t *testing.T) {
	for _, name := range []string{"incrbyfloat", "hincrbyfloat"} {
		cmd := NewBaseCmd([][]byte{[]byte(name), []byte("k")})
		got := cmd.Error(core.ErrValueType)
		want := ErrInvalidFloat.Error() + " (" + name + ")"
		if got != want {
			t.Fatalf("%s: want %q, got %q", name, want, got)
		}
	}
}
