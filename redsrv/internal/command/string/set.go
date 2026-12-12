package string

import (
	"time"

	"github.com/nalgeon/redka/internal/core"
	"github.com/nalgeon/redka/redsrv/internal/parser"
	"github.com/nalgeon/redka/redsrv/internal/redis"
)

// Set sets the string value of a key.
// The key is created if it doesn't exist.
// SET key value [NX | XX] [GET] [EX seconds | PX milliseconds | EXAT unix-time-seconds | PXAT unix-time-milliseconds | KEEPTTL]
// https://redis.io/commands/set
type Set struct {
	redis.BaseCmd
	key        string
	value      []byte
	ifNX       bool
	ifXX       bool
	get        bool
	ttl        time.Duration
	at         time.Time
	keepTTL    bool
	expirePast bool // the requested absolute expiration time is in the past
}

func ParseSet(b redis.BaseCmd) (Set, error) {
	cmd := Set{BaseCmd: b}

	// Parse the command arguments.
	var ttlSec, ttlMs, atSec, atMs int
	var hasTTL, hasAT bool
	err := parser.New(
		parser.String(&cmd.key),
		parser.Bytes(&cmd.value),
		parser.OneOf(
			parser.Flag("nx", &cmd.ifNX),
			parser.Flag("xx", &cmd.ifXX),
		),
		parser.Flag("get", &cmd.get),
		parser.OneOf(
			parser.NamedInt("ex", &ttlSec, &hasTTL),
			parser.NamedInt("px", &ttlMs, &hasTTL),
			parser.NamedInt("exat", &atSec, &hasAT),
			parser.NamedInt("pxat", &atMs, &hasAT),
			parser.Flag("keepttl", &cmd.keepTTL),
		),
	).Required(2).Run(cmd.Args())
	if err != nil {
		return Set{}, err
	}

	// Set the relative expiration time. A non-positive TTL is invalid,
	// matching Redis and keeping the value from ever being observable.
	if hasTTL {
		switch {
		case ttlSec != 0:
			cmd.ttl = time.Duration(ttlSec) * time.Second
		case ttlMs != 0:
			cmd.ttl = time.Duration(ttlMs) * time.Millisecond
		}
		if cmd.ttl <= 0 {
			return Set{}, redis.ErrInvalidExpireTime
		}
	}

	// Set the absolute expiration time. A timestamp in the past marks
	// the key for immediate deletion (see Set.runExpired).
	if hasAT {
		switch {
		case atSec != 0:
			cmd.at = time.Unix(int64(atSec), 0)
		case atMs != 0:
			cmd.at = time.Unix(0, int64(atMs)*int64(time.Millisecond))
		}
		cmd.expirePast = !cmd.at.After(time.Now())
	}

	return cmd, nil
}

func (cmd Set) Run(w redis.Writer, red redis.Redka) (any, error) {
	// An absolute expiration time in the past deletes the key immediately,
	// so the value never becomes observable with the requested expiration.
	// This matches Redis and the embedded API, where a key with an already
	// elapsed expiration time reads as absent.
	if cmd.expirePast {
		return cmd.runExpired(w, red)
	}

	if !cmd.ifNX && !cmd.ifXX && !cmd.get && !cmd.keepTTL && cmd.at.IsZero() {
		// Simple SET without additional options (except ttl).
		err := red.Str().SetExpire(cmd.key, cmd.value, cmd.ttl)
		if err != nil {
			w.WriteError(cmd.Error(err))
			return nil, err
		}
		w.WriteString("OK")
		return true, nil
	}

	// SET with additional options.
	op := red.Str().SetWith(cmd.key, cmd.value)
	if cmd.ifXX {
		op = op.IfExists()
	} else if cmd.ifNX {
		op = op.IfNotExists()
	}
	if cmd.ttl > 0 {
		op = op.TTL(cmd.ttl)
	} else if !cmd.at.IsZero() {
		op = op.At(cmd.at)
	} else if cmd.keepTTL {
		op = op.KeepTTL()
	}
	out, err := op.Run()

	// Determine the output status.
	var ok bool
	if cmd.ifXX {
		ok = out.Updated
	} else if cmd.ifNX {
		ok = out.Created
	} else {
		ok = err == nil
	}

	// Write the output.
	if err != nil {
		w.WriteError(cmd.Error(err))
		return nil, err
	}

	if cmd.get {
		if out.Created {
			// no previous value
			w.WriteNull()
			return core.Value(nil), nil
		}
		// GET given: The previous value of the key.
		w.WriteBulk(out.Prev)
		return out.Prev, nil
	} else {
		// GET not given: Operation was aborted (conflict with one of the XX/NX options).
		if !ok {
			w.WriteNull()
			return false, nil
		}
		// GET not given: The key was set.
		w.WriteString("OK")
		return true, nil
	}
}

// runExpired handles SET with an absolute expiration time in the past.
// The key is deleted instead of being created or updated, so no value
// is ever published with an elapsed expiration.
func (cmd Set) runExpired(w redis.Writer, red redis.Redka) (any, error) {
	// With NX or XX, do not create or overwrite the key.
	if cmd.ifNX || cmd.ifXX {
		if cmd.get {
			// Report the previous value if the key is a string.
			prev, err := red.Str().Get(cmd.key)
			if err == core.ErrNotFound {
				w.WriteNull()
				return core.Value(nil), nil
			}
			if err != nil {
				w.WriteError(cmd.Error(err))
				return nil, err
			}
			w.WriteBulk(prev)
			return prev, nil
		}
		w.WriteNull()
		return false, nil
	}

	if cmd.get {
		// Read the previous value before deleting, like Redis does.
		prev, err := red.Str().Get(cmd.key)
		if err != nil && err != core.ErrNotFound {
			w.WriteError(cmd.Error(err))
			return nil, err
		}
		if _, err := red.Key().Delete(cmd.key); err != nil {
			w.WriteError(cmd.Error(err))
			return nil, err
		}
		if err == core.ErrNotFound {
			w.WriteNull()
			return core.Value(nil), nil
		}
		w.WriteBulk(prev)
		return prev, nil
	}

	if _, err := red.Key().Delete(cmd.key); err != nil {
		w.WriteError(cmd.Error(err))
		return nil, err
	}
	w.WriteString("OK")
	return true, nil
}
