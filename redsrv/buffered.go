package redsrv

import (
	"github.com/tidwall/redcon"
)

// bufferedConn captures command responses inside a MULTI/EXEC transaction
// instead of sending them to the client immediately.
//
// A transaction is atomic: if one of the queued commands fails, the whole
// transaction is rolled back and the client must receive a single error
// reply. Writing replies straight to the connection would send the array
// header and the replies of the earlier commands before the failure is
// known, leaving the connection with a truncated array and shifting every
// subsequent reply (the client would keep reading stale values). Buffering
// keeps the wire protocol consistent whether the transaction commits or
// aborts, so the connection stays usable after a failure.
type bufferedConn struct {
	redcon.Conn
	parts [][]byte
}

// newBufferedConn wraps a connection with an empty response buffer.
func newBufferedConn(conn redcon.Conn) *bufferedConn {
	return &bufferedConn{Conn: conn}
}

func (c *bufferedConn) WriteError(msg string) {
	c.write(redcon.AppendError(nil, msg))
}

func (c *bufferedConn) WriteString(str string) {
	c.write(redcon.AppendString(nil, str))
}

func (c *bufferedConn) WriteBulk(bulk []byte) {
	c.write(redcon.AppendBulk(nil, bulk))
}

func (c *bufferedConn) WriteBulkString(bulk string) {
	c.write(redcon.AppendBulkString(nil, bulk))
}

func (c *bufferedConn) WriteInt(num int) {
	c.write(redcon.AppendInt(nil, int64(num)))
}

func (c *bufferedConn) WriteInt64(num int64) {
	c.write(redcon.AppendInt(nil, num))
}

func (c *bufferedConn) WriteUint64(num uint64) {
	c.write(redcon.AppendUint(nil, num))
}

func (c *bufferedConn) WriteArray(count int) {
	c.write(redcon.AppendArray(nil, count))
}

func (c *bufferedConn) WriteNull() {
	c.write(redcon.AppendNull(nil))
}

func (c *bufferedConn) WriteRaw(data []byte) {
	c.write(data)
}

func (c *bufferedConn) WriteAny(v any) {
	c.write(redcon.AppendAny(nil, v))
}

// write appends an encoded reply to the buffer.
func (c *bufferedConn) write(p []byte) {
	c.parts = append(c.parts, p)
}

// flush sends all buffered replies to the underlying connection,
// in the order they were written.
func (c *bufferedConn) flush() {
	for _, part := range c.parts {
		c.Conn.WriteRaw(part)
	}
	c.parts = nil
}

// discard drops all buffered replies.
// Used when the transaction is rolled back.
func (c *bufferedConn) discard() {
	c.parts = nil
}
