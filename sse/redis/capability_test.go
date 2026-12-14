package sse

import (
	"testing"
	"time"

	zsse "go.zerohttp.dev/zerohttp/v2/sse"
)

// fakeSSEConn is a minimal zsse.Connection. The capability tests use it to
// exercise write paths that a real core connection may not expose, depending
// on the core release the module is built against.
type fakeSSEConn struct {
	sent    []zsse.Event
	sendErr error
	done    chan struct{}
}

func newFakeSSEConn() *fakeSSEConn {
	return &fakeSSEConn{done: make(chan struct{})}
}

func (f *fakeSSEConn) Send(event zsse.Event) error {
	if f.sendErr != nil {
		return f.sendErr
	}
	f.sent = append(f.sent, event)
	return nil
}

func (f *fakeSSEConn) SendComment(string) error { return nil }
func (f *fakeSSEConn) Close() error             { return nil }
func (f *fakeSSEConn) SetRetry(time.Duration) error {
	return nil
}
func (f *fakeSSEConn) Done() <-chan struct{} { return f.done }

type fakeTimeoutSetter struct {
	*fakeSSEConn
	timeout time.Duration
}

func (f *fakeTimeoutSetter) SetWriteTimeout(timeout time.Duration) {
	f.timeout = timeout
}

type fakeTimedSender struct {
	*fakeSSEConn
	called  bool
	timeout time.Duration
}

func (f *fakeTimedSender) SendWithTimeout(event zsse.Event, timeout time.Duration) error {
	f.called = true
	f.timeout = timeout
	return f.Send(event)
}

func TestReplayFilterConnSendUsesConnectionWritePath(t *testing.T) {
	setter := &fakeTimeoutSetter{fakeSSEConn: newFakeSSEConn()}
	conn := &replayFilterConn{
		Connection: setter,
		state: &replayFilterState{
			tracker:      newReplayTracker("", -1, ""),
			writeTimeout: 5 * time.Second,
		},
	}
	event := zsse.Event{ID: "1-0", Data: []byte("payload")}

	if err := conn.Send(event); err != nil {
		t.Fatalf("Send returned %v", err)
	}
	if setter.timeout != 0 {
		t.Fatalf("SetWriteTimeout was called with %s; the connection's own timeout should be used", setter.timeout)
	}
	if len(setter.sent) != 1 || setter.sent[0].ID != event.ID {
		t.Fatalf("event was not sent through the connection: %+v", setter.sent)
	}
}

func TestReplayFilterConnSendFallsBackToSendWithTimeout(t *testing.T) {
	sender := &fakeTimedSender{fakeSSEConn: newFakeSSEConn()}
	conn := &replayFilterConn{
		Connection: sender,
		state: &replayFilterState{
			tracker:      newReplayTracker("", -1, ""),
			writeTimeout: 3 * time.Second,
		},
	}
	event := zsse.Event{ID: "2-0", Data: []byte("payload")}

	if err := conn.Send(event); err != nil {
		t.Fatalf("Send returned %v", err)
	}
	if !sender.called {
		t.Fatal("SendWithTimeout was not called")
	}
	if sender.timeout != 3*time.Second {
		t.Fatalf("SendWithTimeout got %s, want %s", sender.timeout, 3*time.Second)
	}
	if len(sender.sent) != 1 || sender.sent[0].ID != event.ID {
		t.Fatalf("event was not sent through the sender: %+v", sender.sent)
	}
}

func TestSetStreamWriteTimeout(t *testing.T) {
	setter := &fakeTimeoutSetter{fakeSSEConn: newFakeSSEConn()}
	setStreamWriteTimeout(setter, 7*time.Second)
	if setter.timeout != 7*time.Second {
		t.Fatalf("SetWriteTimeout got %s, want %s", setter.timeout, 7*time.Second)
	}

	// A connection without the setter must not panic.
	setStreamWriteTimeout(newFakeSSEConn(), 7*time.Second)
}

func TestSendDuringReplayUsesSendWithTimeout(t *testing.T) {
	sender := &fakeTimedSender{fakeSSEConn: newFakeSSEConn()}
	b := &Broadcaster{hub: &zsse.Hub{WriteTimeout: 4 * time.Second}}
	event := zsse.Event{ID: "3-0", Data: []byte("payload")}

	if err := b.sendDuringReplay(nil, sender, event); err != nil {
		t.Fatalf("sendDuringReplay returned %v", err)
	}
	if !sender.called {
		t.Fatal("SendWithTimeout was not called")
	}
	if sender.timeout != 4*time.Second {
		t.Fatalf("SendWithTimeout got %s, want %s", sender.timeout, 4*time.Second)
	}
	if len(sender.sent) != 1 || sender.sent[0].ID != event.ID {
		t.Fatalf("event was not sent through the sender: %+v", sender.sent)
	}
}
