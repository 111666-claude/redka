package key

import (
	"time"

	"github.com/nalgeon/redka/internal/core"
	"github.com/nalgeon/redka/redsrv/internal/parser"
	"github.com/nalgeon/redka/redsrv/internal/redis"
)

// Sets the expiration time of a key in seconds.
// EXPIRE key seconds
// https://redis.io/commands/expire
type Expire struct {
	redis.BaseCmd
	key string
	ttl time.Duration
}

func ParseExpire(b redis.BaseCmd, multi int) (Expire, error) {
	cmd := Expire{BaseCmd: b}

	var ttl int
	err := parser.New(
		parser.String(&cmd.key),
		parser.Int(&ttl),
	).Required(2).Run(cmd.Args())
	if err != nil {
		return Expire{}, err
	}

	cmd.ttl = time.Duration(multi*ttl) * time.Millisecond
	return cmd, nil
}

func (cmd Expire) Run(w redis.Writer, red redis.Redka) (any, error) {
	// A non-positive TTL is already in the past, so delete the key
	// instead of leaving it with an unreachable expiration time.
	// This matches Redis and the behavior of the embedded API, where
	// Expire with a non-positive duration expires the key immediately.
	if cmd.ttl <= 0 {
		n, err := red.Key().Delete(cmd.key)
		if err != nil {
			w.WriteError(cmd.Error(err))
			return nil, err
		}
		w.WriteInt(n)
		return n > 0, nil
	}

	err := red.Key().Expire(cmd.key, cmd.ttl)
	if err != nil && err != core.ErrNotFound {
		w.WriteError(cmd.Error(err))
		return nil, err
	}
	if err == core.ErrNotFound {
		w.WriteInt(0)
		return false, nil
	}
	w.WriteInt(1)
	return true, nil
}
