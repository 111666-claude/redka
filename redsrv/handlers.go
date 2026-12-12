package redsrv

import (
	"log/slog"
	"time"

	"github.com/nalgeon/redka"
	"github.com/nalgeon/redka/redsrv/internal/command"
	"github.com/nalgeon/redka/redsrv/internal/redis"
	"github.com/tidwall/redcon"
)

// createHandlers returns the server command handlers.
func createHandlers(db *redka.DB) redcon.HandlerFunc {
	return logging(parse(multi(handle(db))), db.Log())
}

// logging logs the command processing time.
func logging(next redcon.HandlerFunc, log *slog.Logger) redcon.HandlerFunc {
	return func(conn redcon.Conn, cmd redcon.Command) {
		start := time.Now()
		next(conn, cmd)
		log.Debug("process command", "client", conn.RemoteAddr(),
			"name", string(cmd.Args[0]), "time", time.Since(start))
	}
}

// parse parses the command arguments.
func parse(next redcon.HandlerFunc) redcon.HandlerFunc {
	return func(conn redcon.Conn, cmd redcon.Command) {
		pcmd, err := command.Parse(cmd.Args)
		if err != nil {
			// The parsed command may be a zero value, so build the
			// error from the actual command name sent by the client.
			base := redis.NewBaseCmd(cmd.Args)
			conn.WriteError(base.Error(err))
			return
		}
		state := getState(conn)
		state.push(pcmd)
		next(conn, cmd)
	}
}

// multi handles the MULTI, EXEC, and DISCARD commands and delegates
// the rest to the next handler either in multi or single mode.
func multi(next redcon.HandlerFunc) redcon.HandlerFunc {
	return func(conn redcon.Conn, cmd redcon.Command) {
		name := normName(cmd)
		state := getState(conn)
		if state.inMulti {
			switch name {
			case "multi":
				state.pop()
				conn.WriteError(redis.ErrNestedMulti.Error())
			case "exec":
				state.pop()
				next(conn, cmd)
				state.inMulti = false
			case "discard":
				state.clear()
				conn.WriteString("OK")
				state.inMulti = false
			default:
				conn.WriteString("QUEUED")
			}
		} else {
			switch name {
			case "multi":
				state.inMulti = true
				state.pop()
				conn.WriteString("OK")
			case "exec":
				state.pop()
				conn.WriteError(redis.ErrNotInMulti.Error())
			case "discard":
				state.pop()
				conn.WriteError(redis.ErrNotInMulti.Error())
			default:
				next(conn, cmd)
			}
		}
	}
}

// handle processes the command in either multi or single mode.
func handle(db *redka.DB) redcon.HandlerFunc {
	return func(conn redcon.Conn, cmd redcon.Command) {
		state := getState(conn)
		if state.inMulti {
			handleMulti(conn, state, db)
		} else {
			handleSingle(conn, state, db)
		}
		state.clear()
	}
}

// handleMulti processes a batch of commands in a transaction.
//
// All command replies are buffered while the transaction runs. If every
// command succeeds, the transaction commits and the buffered replies are
// sent inside a single array. If any command fails, the transaction is
// rolled back, the buffer is discarded and the client receives a single
// error reply, so no partially written value is ever observable and the
// connection stays in sync with the client.
func handleMulti(conn redcon.Conn, state *connState, db *redka.DB) {
	buf := newBufferedConn(conn)
	// Track the command that fails, so the error reply uses its name
	// and Redis error category (see redis.BaseCmd.Error).
	var failed redis.Cmd
	err := db.Update(func(tx *redka.Tx) error {
		for _, pcmd := range state.cmds {
			_, err := pcmd.Run(buf, redis.RedkaTx(tx))
			if err != nil {
				failed = pcmd
				db.Log().Warn("run multi command", "client", conn.RemoteAddr(),
					"name", pcmd.Name(), "err", err)
				return err
			}
		}
		return nil
	})
	if err != nil {
		// Rolled back: drop every reply produced inside the transaction
		// and report the failure as a single error.
		buf.discard()
		if failed != nil {
			conn.WriteError(failed.Error(err))
		} else {
			// The transaction itself failed to start (e.g. the database
			// is read-only), so no command name is available.
			conn.WriteError(err.Error())
		}
		db.Log().Warn("run multi", "client", conn.RemoteAddr(), "err", err)
		return
	}
	// Committed: send the array header followed by the buffered replies.
	conn.WriteArray(len(state.cmds))
	buf.flush()
}

// handleSingle processes a single command.
func handleSingle(conn redcon.Conn, state *connState, db *redka.DB) {
	pcmd := state.pop()
	_, err := pcmd.Run(conn, redis.RedkaDB(db))
	if err != nil {
		db.Log().Warn("run single command", "client", conn.RemoteAddr(),
			"name", pcmd.Name(), "err", err)
		return
	}
}
