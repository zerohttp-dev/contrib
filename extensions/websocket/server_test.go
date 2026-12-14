package websocket

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	zwebsocket "go.zerohttp.dev/zerohttp/v2/extensions/websocket"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func TestNewUpgrader(t *testing.T) {
	tests := []struct {
		name      string
		upgrader  *websocket.Upgrader
		wantCheck bool
	}{
		{
			name:      "nil upgrader uses default",
			upgrader:  nil,
			wantCheck: false,
		},
		{
			name: "custom upgrader",
			upgrader: &websocket.Upgrader{
				CheckOrigin: func(r *http.Request) bool { return true },
			},
			wantCheck: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u := NewUpgrader(tt.upgrader)

			zhtest.AssertNotNil(t, u)
			zhtest.AssertNotNil(t, u.upgrader)
			if tt.wantCheck {
				zhtest.AssertNotNil(t, u.upgrader.CheckOrigin)
			}
		})
	}
}

func TestUpgrader_Upgrade(t *testing.T) {
	upgrader := &websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}
	u := NewUpgrader(upgrader)

	// Create test server
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := u.Upgrade(w, r)
		zhtest.AssertNoError(t, err)
		defer func() { _ = conn.Close() }()

		// Echo back
		msgType, msg, err := conn.ReadMessage(r.Context())
		if err != nil {
			return
		}
		_ = conn.WriteMessage(r.Context(), msgType, msg)
	}))
	defer srv.Close()

	// Connect with WebSocket client
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	ws, _, err := websocket.DefaultDialer.Dial(wsURL, nil) //nolint:bodyclose // the WebSocket connection owns the response
	zhtest.AssertNoError(t, err)
	defer func() { _ = ws.Close() }()

	// Send message
	testMsg := []byte("hello")
	err = ws.WriteMessage(websocket.TextMessage, testMsg)
	zhtest.AssertNoError(t, err)

	// Read response
	_, resp, err := ws.ReadMessage()
	zhtest.AssertNoError(t, err)
	zhtest.AssertEqual(t, string(testMsg), string(resp))
}

func TestUpgrader_Upgrade_ImplementsInterface(t *testing.T) {
	u := NewUpgrader(nil)

	// Verify Upgrader implements config.WebSocketUpgrader
	var _ zwebsocket.Upgrader = u
}

func TestUpgrader_Upgrade_Error(t *testing.T) {
	upgrader := &websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return false }, // Reject all origins
	}
	u := NewUpgrader(upgrader)

	// Create test server that expects upgrade to fail
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := u.Upgrade(w, r)
		zhtest.AssertError(t, err)
		// Error is expected, return 400
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	// Try to connect with WebSocket client - should fail
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	_, _, err := websocket.DefaultDialer.Dial(wsURL, nil) //nolint:bodyclose // the dial failed, there is no connection to own
	zhtest.AssertError(t, err)
}

func TestConn_ReadWrite(t *testing.T) {
	upgrader := &websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}

	// Create test server
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gorillaConn, err := upgrader.Upgrade(w, r, nil)
		zhtest.AssertNoError(t, err)

		conn := &Conn{conn: gorillaConn}
		defer func() { _ = conn.Close() }()

		// Echo
		msgType, msg, err := conn.ReadMessage(r.Context())
		if err != nil {
			return
		}
		_ = conn.WriteMessage(r.Context(), msgType, msg)
	}))
	defer srv.Close()

	// Connect
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	ws, _, err := websocket.DefaultDialer.Dial(wsURL, nil) //nolint:bodyclose // the WebSocket connection owns the response
	zhtest.AssertNoError(t, err)
	defer func() { _ = ws.Close() }()

	// Test message
	testMsg := []byte("test message")
	err = ws.WriteMessage(websocket.TextMessage, testMsg)
	zhtest.AssertNoError(t, err)

	_, resp, err := ws.ReadMessage()
	zhtest.AssertNoError(t, err)
	zhtest.AssertEqual(t, string(testMsg), string(resp))
}

func TestConn_RemoteAddr(t *testing.T) {
	upgrader := &websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}

	var remoteAddr string
	var wg sync.WaitGroup
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer wg.Done()
		gorillaConn, err := upgrader.Upgrade(w, r, nil)
		zhtest.AssertNoError(t, err)

		conn := &Conn{conn: gorillaConn}
		defer func() { _ = conn.Close() }()

		remoteAddr = conn.RemoteAddr().String()
	}))
	defer srv.Close()

	// Connect
	wg.Add(1)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	ws, _, err := websocket.DefaultDialer.Dial(wsURL, nil) //nolint:bodyclose // the WebSocket connection owns the response
	zhtest.AssertNoError(t, err)
	defer func() { _ = ws.Close() }()

	wg.Wait()
	zhtest.AssertNotEmpty(t, remoteAddr)
}

func TestConn_ImplementsInterface(t *testing.T) {
	// Verify Conn implements config.WebSocketConn
	var _ zwebsocket.Connection = (*Conn)(nil)
}

func TestConn_Close(t *testing.T) {
	upgrader := &websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}

	closeCalled := false
	var wg sync.WaitGroup
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer wg.Done()
		gorillaConn, err := upgrader.Upgrade(w, r, nil)
		zhtest.AssertNoError(t, err)

		conn := &Conn{conn: gorillaConn}
		err = conn.Close()
		if err == nil {
			closeCalled = true
		}
	}))
	defer srv.Close()

	// Connect and immediately close
	wg.Add(1)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	ws, _, err := websocket.DefaultDialer.Dial(wsURL, nil) //nolint:bodyclose // the WebSocket connection owns the response
	zhtest.AssertNoError(t, err)
	_ = ws.Close()

	wg.Wait()
	zhtest.AssertTrue(t, closeCalled)
}

// dialTestServer upgrades the request and runs handle before closing the
// connection. It returns the server and the connected client.
func dialTestServer(t *testing.T, handle func(*Conn, *http.Request)) *websocket.Conn {
	t.Helper()
	upgrader := NewUpgrader(&websocket.Upgrader{
		CheckOrigin: func(*http.Request) bool { return true },
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		zconn, err := upgrader.Upgrade(w, r)
		zhtest.AssertNoError(t, err)

		conn, ok := zconn.(*Conn)
		zhtest.AssertTrue(t, ok)
		defer func() { _ = conn.Close() }()
		handle(conn, r)
	}))
	t.Cleanup(srv.Close)

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	ws, _, err := websocket.DefaultDialer.Dial(wsURL, nil) //nolint:bodyclose // the WebSocket connection owns the response //nolint:bodyclose // the WebSocket connection owns the response
	zhtest.AssertNoError(t, err)
	t.Cleanup(func() { _ = ws.Close() })
	return ws
}

func TestConn_ReadMessage_CanceledContext(t *testing.T) {
	result := make(chan error, 1)
	dialTestServer(t, func(conn *Conn, r *http.Request) {
		ctx, cancel := context.WithCancel(r.Context())
		go func() {
			time.Sleep(20 * time.Millisecond)
			cancel()
		}()
		_, _, err := conn.ReadMessage(ctx)
		result <- err
	})

	select {
	case err := <-result:
		zhtest.AssertErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		zhtest.AssertFail(t, "ReadMessage did not return after context cancellation")
	}
}

func TestConn_ReadMessage_Deadline(t *testing.T) {
	result := make(chan error, 1)
	dialTestServer(t, func(conn *Conn, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 20*time.Millisecond)
		defer cancel()
		_, _, err := conn.ReadMessage(ctx)
		result <- err
	})

	select {
	case err := <-result:
		zhtest.AssertErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(2 * time.Second):
		zhtest.AssertFail(t, "ReadMessage did not return after its deadline")
	}
}

func TestConn_WriteMessage_Context(t *testing.T) {
	type writeResult struct {
		deadlineErr error
		canceledErr error
	}
	result := make(chan writeResult, 1)
	dialTestServer(t, func(conn *Conn, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		deadlineErr := conn.WriteMessage(ctx, zwebsocket.TextMessage, []byte("ok"))

		canceled, cancelNow := context.WithCancel(r.Context())
		cancelNow()
		canceledErr := conn.WriteMessage(canceled, zwebsocket.TextMessage, []byte("no"))

		result <- writeResult{deadlineErr: deadlineErr, canceledErr: canceledErr}
	})

	select {
	case got := <-result:
		zhtest.AssertNoError(t, got.deadlineErr)
		zhtest.AssertErrorIs(t, got.canceledErr, context.Canceled)
	case <-time.After(2 * time.Second):
		zhtest.AssertFail(t, "WriteMessage did not return")
	}
}

func TestConn_ReadMessage_AlreadyCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var conn Conn
	_, _, err := conn.ReadMessage(ctx)
	zhtest.AssertErrorIs(t, err, context.Canceled)
}

func TestConn_ClosedConnectionErrors(t *testing.T) {
	results := make(chan error, 2)
	dialTestServer(t, func(conn *Conn, r *http.Request) {
		_ = conn.Close()
		_, _, readErr := conn.ReadMessage(r.Context())
		results <- readErr
		results <- conn.WriteMessage(r.Context(), zwebsocket.TextMessage, []byte("x"))
	})

	for range 2 {
		select {
		case err := <-results:
			zhtest.AssertError(t, err)
		case <-time.After(2 * time.Second):
			zhtest.AssertFail(t, "closed connection operation did not return")
		}
	}
}

type pastDeadlineContext struct{ context.Context }

func (pastDeadlineContext) Deadline() (time.Time, bool) {
	return time.Now().Add(-time.Second), true
}

type timeoutTestError struct{}

func (timeoutTestError) Error() string   { return "i/o timeout" }
func (timeoutTestError) Timeout() bool   { return true }
func (timeoutTestError) Temporary() bool { return true }

func TestContextOrCloseError_PastDeadlineTimeout(t *testing.T) {
	ctx := pastDeadlineContext{Context: context.Background()}
	err := contextOrCloseError(ctx, timeoutTestError{})
	zhtest.AssertErrorIs(t, err, context.DeadlineExceeded)
}

func TestUpgrader_DefaultReadLimit(t *testing.T) {
	result := make(chan error, 1)
	ws := dialTestServer(t, func(conn *Conn, r *http.Request) {
		_, _, err := conn.ReadMessage(r.Context())
		result <- err
	})

	zhtest.AssertNoError(t, ws.WriteMessage(
		websocket.TextMessage,
		bytes.Repeat([]byte("x"), DefaultReadLimit+1),
	))

	select {
	case err := <-result:
		zhtest.AssertErrorIs(t, err, websocket.ErrReadLimit)
	case <-time.After(2 * time.Second):
		t.Fatal("ReadMessage did not return after exceeding DefaultReadLimit")
	}
}

func TestConn_SetReadLimit(t *testing.T) {
	result := make(chan error, 1)
	ws := dialTestServer(t, func(conn *Conn, r *http.Request) {
		conn.SetReadLimit(4)
		_, _, err := conn.ReadMessage(r.Context())
		result <- err
	})

	zhtest.AssertNoError(t, ws.WriteMessage(websocket.TextMessage, []byte("too long")))

	select {
	case err := <-result:
		zhtest.AssertErrorIs(t, err, websocket.ErrReadLimit)
	case <-time.After(2 * time.Second):
		t.Fatal("ReadMessage did not return after exceeding the read limit")
	}

	_, _, err := ws.ReadMessage()
	zhtest.AssertTrue(t, zwebsocket.IsCloseError(err, zwebsocket.CloseMessageTooBig))
}

func TestConn_ReadMessage_BoundsDecompressedSize(t *testing.T) {
	upgrader := NewUpgrader(&websocket.Upgrader{
		CheckOrigin:       func(*http.Request) bool { return true },
		EnableCompression: true,
	})
	result := make(chan error, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		zconn, err := upgrader.Upgrade(w, r)
		if err != nil {
			result <- err
			return
		}
		conn := zconn.(*Conn)
		defer func() { _ = conn.Close() }()

		conn.SetReadLimit(1024)
		_, _, err = conn.ReadMessage(r.Context())
		result <- err
	}))
	defer srv.Close()

	dialer := websocket.Dialer{EnableCompression: true}
	ws, _, err := dialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil) //nolint:bodyclose // the WebSocket connection owns the response
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = ws.Close() }()

	// The message compresses well below the wire limit but inflates past the
	// message limit.
	payload := bytes.Repeat([]byte("x"), 64<<10)
	if err := ws.WriteMessage(websocket.TextMessage, payload); err != nil {
		t.Fatalf("write: %v", err)
	}

	select {
	case err := <-result:
		if !errors.Is(err, websocket.ErrReadLimit) {
			t.Fatalf("ReadMessage error = %v, want websocket.ErrReadLimit", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ReadMessage did not return after the decompressed limit")
	}

	_, _, err = ws.ReadMessage()
	zhtest.AssertTrue(t, zwebsocket.IsCloseError(err, zwebsocket.CloseMessageTooBig))
}

func TestConn_SetReadDeadlineInterruptsRead(t *testing.T) {
	result := make(chan error, 1)
	dialTestServer(t, func(conn *Conn, r *http.Request) {
		go func() {
			time.Sleep(20 * time.Millisecond)
			_ = conn.SetReadDeadline(time.Now())
		}()
		_, _, err := conn.ReadMessage(r.Context())
		result <- err
	})

	select {
	case err := <-result:
		zhtest.AssertTrue(t, isTimeout(err))
	case <-time.After(2 * time.Second):
		t.Fatal("ReadMessage did not return after its deadline")
	}
}

func TestConn_SetWriteDeadline(t *testing.T) {
	result := make(chan error, 1)
	dialTestServer(t, func(conn *Conn, r *http.Request) {
		result <- conn.SetWriteDeadline(time.Now().Add(time.Second))
	})

	select {
	case err := <-result:
		zhtest.AssertNoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("SetWriteDeadline did not return")
	}
}

func TestConn_ReadMessage_TranslatesCloseError(t *testing.T) {
	result := make(chan error, 1)
	ws := dialTestServer(t, func(conn *Conn, r *http.Request) {
		_, _, err := conn.ReadMessage(r.Context())
		result <- err
	})

	zhtest.AssertNoError(t, ws.WriteMessage(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseGoingAway, "bye"),
	))

	select {
	case err := <-result:
		zhtest.AssertTrue(t, zwebsocket.IsCloseError(err, zwebsocket.CloseGoingAway))
		var closeErr *zwebsocket.CloseError
		zhtest.AssertTrue(t, errors.As(err, &closeErr))
		zhtest.AssertEqual(t, zwebsocket.CloseGoingAway, closeErr.Code)
		zhtest.AssertEqual(t, "bye", closeErr.Reason)
	case <-time.After(2 * time.Second):
		zhtest.AssertFail(t, "ReadMessage did not return the close error")
	}
}
