package parser

import (
	"testing"

	"github.com/nalgeon/be"
)

func TestFlag(t *testing.T) {
	tests := []struct {
		title string
		name  string
		args  [][]byte
		match bool
		rest  [][]byte
	}{
		{
			title: "flag_flag",
			name:  "flag",
			args:  [][]byte{[]byte("flag")},
			match: true,
			rest:  [][]byte{},
		},
		{
			title: "flag_notflag",
			name:  "flag",
			args:  [][]byte{[]byte("notflag")},
			match: false,
			rest:  [][]byte{[]byte("notflag")},
		},
		{
			title: "flag_FLAG",
			name:  "flag",
			args:  [][]byte{[]byte("FLAG")},
			match: true,
			rest:  [][]byte{},
		},
		{
			title: "FLAG_flag",
			name:  "FLAG",
			args:  [][]byte{[]byte("flag")},
			match: true,
			rest:  [][]byte{},
		},
		{
			title: "flag_bytes",
			name:  "flag",
			args:  [][]byte{{0, 0, 0}},
			match: false,
			rest:  [][]byte{{0, 0, 0}},
		},
		{
			title: "flag_empty",
			name:  "flag",
			args:  [][]byte{},
			match: false,
			rest:  [][]byte{},
		},
		{
			title: "flag_flag_other",
			name:  "flag",
			args:  [][]byte{[]byte("flag"), []byte("other")},
			match: true,
			rest:  [][]byte{[]byte("other")},
		},
	}

	for _, test := range tests {
		t.Run(test.title, func(t *testing.T) {
			var dest bool
			parser := Flag(test.name, &dest)
			match, rest, err := parser(test.args)
			be.Err(t, err, nil)
			be.Equal(t, match, test.match)
			be.Equal(t, dest, test.match)
			be.Equal(t, rest, test.rest)
		})
	}
}

func TestNamedInt(t *testing.T) {
	t.Run("parses value and records presence", func(t *testing.T) {
		var dest int
		var seen bool
		parser := NamedInt("ex", &dest, &seen)
		match, rest, err := parser([][]byte{[]byte("ex"), []byte("10"), []byte("nx")})
		be.Err(t, err, nil)
		be.Equal(t, match, true)
		be.Equal(t, dest, 10)
		be.Equal(t, seen, true)
		be.Equal(t, rest, [][]byte{[]byte("nx")})
	})

	t.Run("zero value still records presence", func(t *testing.T) {
		var dest int
		var seen bool
		parser := NamedInt("ex", &dest, &seen)
		match, _, err := parser([][]byte{[]byte("ex"), []byte("0")})
		be.Err(t, err, nil)
		be.Equal(t, match, true)
		be.Equal(t, dest, 0)
		be.Equal(t, seen, true)
	})

	t.Run("case insensitive name", func(t *testing.T) {
		var dest int
		var seen bool
		parser := NamedInt("ex", &dest, &seen)
		match, _, err := parser([][]byte{[]byte("EX"), []byte("5")})
		be.Err(t, err, nil)
		be.Equal(t, match, true)
		be.Equal(t, dest, 5)
	})

	t.Run("does not match other names", func(t *testing.T) {
		var dest int
		var seen bool
		parser := NamedInt("ex", &dest, &seen)
		match, rest, err := parser([][]byte{[]byte("px"), []byte("5")})
		be.Err(t, err, nil)
		be.Equal(t, match, false)
		be.Equal(t, seen, false)
		be.Equal(t, rest, [][]byte{[]byte("px"), []byte("5")})
	})

	t.Run("invalid integer", func(t *testing.T) {
		var dest int
		var seen bool
		parser := NamedInt("ex", &dest, &seen)
		match, _, err := parser([][]byte{[]byte("ex"), []byte("nope")})
		be.Equal(t, err, ErrInvalidInt)
		be.Equal(t, match, true)
		be.Equal(t, seen, false)
	})

	t.Run("missing value", func(t *testing.T) {
		var dest int
		var seen bool
		parser := NamedInt("ex", &dest, &seen)
		match, rest, err := parser([][]byte{[]byte("ex")})
		be.Err(t, err, nil)
		be.Equal(t, match, false)
		be.Equal(t, rest, [][]byte{[]byte("ex")})
	})
}
