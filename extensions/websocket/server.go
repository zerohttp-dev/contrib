package websocket

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	zwebsocket "go.zerohttp.dev/zerohttp/v2/extensions/websocket"
)

// closeTimeout bounds the best-effort close frame sent by Conn.Close.
const closeTimeout = time.Second

// DefaultReadLimit is the maximum size in bytes of a message accepted by
// connections created through Upgrader, measured after decompression. Call
// SetReadLimit on the connection to change it, including to zero to disable
// the check.
const DefaultReadLimit = 1 << 20 // 1 MiB

// Upgrader wraps gorilla/websocket to implement websocket.Upgrader
type Upgrader struct {
	upgrader *websocket.Upgrader
}

// NewUpgrader creates a new WebSocket upgrader adapter.
// If upgrader is nil, a default gorilla/websocket.Upgrader is used.
func NewUpgrader(upgrader *websocket.Upgrader) *Upgrader {
	if upgrader == nil {
		upgrader = &websocket.Upgrader{}
	}
	return &Upgrader{upgrader: upgrader}
}

func (m *Upgrader) Upgrade(w http.ResponseWriter, r *http.Request) (zwebsocket.Connection, error) {
	conn, err := m.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return nil, err
	}
	c := &Conn{conn: conn}
	c.SetReadLimit(DefaultReadLimit)
	return c, nil
}

// Conn wraps gorilla/websocket.Conn to implement websocket.Connection
type Conn struct {
	conn      *websocket.Conn
	readLimit atomic.Int64
}

// ReadMessage reads the next message, honoring ctx's deadline and
// cancellation. Canceling ctx interrupts a blocked read and the returned
// error is ctx.Err(). A close frame sent by the peer is returned as a
// websocket.CloseError.
func (c *Conn) ReadMessage(ctx context.Context) (zwebsocket.MessageType, []byte, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if err := c.conn.SetReadDeadline(deadlineFor(ctx)); err != nil {
		return 0, nil, err
	}
	stop := context.AfterFunc(ctx, func() {
		// Expiring the read deadline interrupts ReadMessage. The next call
		// resets it.
		_ = c.conn.SetReadDeadline(time.Now())
	})
	defer stop()

	messageType, reader, err := c.conn.NextReader()
	if err != nil {
		return 0, nil, contextOrCloseError(ctx, err)
	}
	// gorilla applies the read limit to the wire bytes before inflating a
	// compressed message. Bound the decompressed size too, so permessage-deflate
	// cannot expand a small frame into a large allocation.
	data, err := readMessage(reader, c.readLimit.Load())
	if err != nil {
		if errors.Is(err, websocket.ErrReadLimit) {
			c.closeTooBig()
		}
		return 0, nil, contextOrCloseError(ctx, err)
	}
	return zwebsocket.MessageType(messageType), data, nil
}

// readMessage reads one message, bounding its decompressed size. A non-positive
// limit disables the bound.
func readMessage(r io.Reader, limit int64) ([]byte, error) {
	if limit <= 0 || limit == math.MaxInt64 {
		return io.ReadAll(r)
	}
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, websocket.ErrReadLimit
	}
	return data, nil
}

// closeTooBig sends a CloseMessageTooBig frame and closes the connection,
// matching gorilla's behavior when the wire message exceeds the read limit.
// ReadMessage uses it when the decompressed message exceeds the limit, which
// gorilla's own check does not cover.
func (c *Conn) closeTooBig() {
	_ = c.conn.WriteControl(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseMessageTooBig, ""),
		time.Now().Add(closeTimeout),
	)
	_ = c.conn.Close()
}

// WriteMessage writes a message, honoring ctx's deadline and cancellation.
// Canceling ctx interrupts a blocked write and the returned error is ctx.Err().
func (c *Conn) WriteMessage(ctx context.Context, messageType zwebsocket.MessageType, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := c.conn.SetWriteDeadline(deadlineFor(ctx)); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() {
		// Expiring the write deadline interrupts WriteMessage. The next call
		// resets it.
		_ = c.conn.SetWriteDeadline(time.Now())
	})
	defer stop()

	if err := c.conn.WriteMessage(int(messageType), data); err != nil {
		return contextOrCloseError(ctx, err)
	}
	return nil
}

// SetReadLimit sets the maximum size in bytes of a message read from the
// peer, measured after decompression. A larger message makes ReadMessage send
// a CloseMessageTooBig frame, close the connection, and return ErrReadLimit.
// Connections created through Upgrader start with DefaultReadLimit (1 MiB); a
// zero or negative limit disables the check.
func (c *Conn) SetReadLimit(limit int64) {
	c.readLimit.Store(limit)
	c.conn.SetReadLimit(limit)
}

// SetReadDeadline sets the underlying read deadline directly. ReadMessage
// derives its deadline from its context and resets it on every call, so use
// this only to interrupt a blocked read from another goroutine, for example
// from a watchdog.
func (c *Conn) SetReadDeadline(t time.Time) error {
	return c.conn.SetReadDeadline(t)
}

// SetWriteDeadline sets the underlying write deadline directly. WriteMessage
// derives its deadline from its context and resets it on every call, so use
// this only when managing deadlines outside the context.
func (c *Conn) SetWriteDeadline(t time.Time) error {
	return c.conn.SetWriteDeadline(t)
}

// Close sends a best-effort normal-closure frame, then closes the connection.
// WriteControl may safely run concurrently with other writes.
func (c *Conn) Close() error {
	_ = c.conn.WriteControl(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
		time.Now().Add(closeTimeout),
	)
	return c.conn.Close()
}

func (c *Conn) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

// deadlineFor returns ctx's deadline, or the zero time so a previous call's
// deadline does not leak into this one.
func deadlineFor(ctx context.Context) time.Time {
	if deadline, ok := ctx.Deadline(); ok {
		return deadline
	}
	return time.Time{}
}

// contextOrCloseError reports context cancellation when it caused the
// operation to fail, and otherwise translates gorilla's close error into the
// portable zerohttp type. The connection deadline is derived from ctx, so an
// expired deadline that surfaces as an I/O timeout is reported as
// context.DeadlineExceeded; the transport can time out just before the
// context's own timer records the deadline.
func contextOrCloseError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) && isTimeout(err) {
		return context.DeadlineExceeded
	}
	return translateCloseError(err)
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func translateCloseError(err error) error {
	if closeErr, ok := errors.AsType[*websocket.CloseError](err); ok {
		return &zwebsocket.CloseError{
			Code:   zwebsocket.CloseCode(closeErr.Code),
			Reason: closeErr.Text,
		}
	}
	return err
}
