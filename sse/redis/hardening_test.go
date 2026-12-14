package sse

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.zerohttp.dev/zerohttp/v2/httpx"
	zsse "go.zerohttp.dev/zerohttp/v2/sse"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func assertPanics(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("%s did not panic", name)
		}
	}()
	fn()
}

func TestNew_PanicsOnInvalidArgs(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newTestRedisClient(t, mr.Addr())

	assertPanics(t, "nil client", func() { New(nil) })
	assertPanics(t, "multiple configs", func() { New(client, Config{}, Config{}) })
	assertPanics(t, "nil replayer client", func() { NewReplayer(nil) })
	assertPanics(t, "multiple replayer configs", func() {
		NewReplayer(client, ReplayerConfig{}, ReplayerConfig{})
	})
}

func TestNew_NoPrefix(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		NoPrefix:   true,
		InstanceID: "no-prefix",
	})

	if b.prefix != "" {
		t.Fatalf("prefix = %q, want empty", b.prefix)
	}
	if got := b.channel("news"); got != "news" {
		t.Fatalf("channel = %q, want news", got)
	}
}

func TestWaitReady(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := b.WaitReady(ctx); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}
}

func TestWaitReady_ClosedPubSub(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	client := redis.NewClient(&redis.Options{
		Addr:        addr,
		DialTimeout: 100 * time.Millisecond,
		MaxRetries:  0,
	})
	t.Cleanup(func() { _ = client.Close() })
	b := New(client)
	t.Cleanup(func() { _ = b.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := b.WaitReady(ctx); err == nil {
		t.Fatal("WaitReady succeeded on a closed Pub/Sub connection")
	}
}

type failingSubOps struct {
	mu       sync.Mutex
	failures int
	calls    int
}

func (f *failingSubOps) Subscribe(context.Context, ...string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.failures > 0 {
		f.failures--
		return errors.New("subscribe failed")
	}
	return nil
}

func (f *failingSubOps) Unsubscribe(context.Context, ...string) error { return nil }

func TestConfirmWaiters_CloseAll(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "waiters"})
	key := subConfirmKey{channel: "confirm:news", kind: "subscribe"}
	first := b.addConfirmWaiter(key)
	second := b.addConfirmWaiter(key)

	b.observeSubscription(&redis.Subscription{Kind: "subscribe", Channel: "confirm:news"})

	for i, waiter := range []chan struct{}{first, second} {
		select {
		case <-waiter:
		default:
			t.Fatalf("waiter %d was not closed", i)
		}
	}
}

func TestConfirmWaiters_RemoveOne(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "waiters"})
	key := subConfirmKey{channel: "confirm:news", kind: "subscribe"}
	removed := b.addConfirmWaiter(key)
	kept := b.addConfirmWaiter(key)

	b.removeConfirmWaiter(key, removed)
	b.observeSubscription(&redis.Subscription{Kind: "subscribe", Channel: "confirm:news"})

	select {
	case <-removed:
		t.Fatal("removed waiter was closed by a later confirmation")
	default:
	}
	select {
	case <-kept:
	default:
		t.Fatal("remaining waiter was not closed")
	}
}

func TestReconcile_KeepsRetryOnNoOp(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "retry"})

	fake := &failingSubOps{failures: 1}
	b.mu.Lock()
	b.subOps = fake
	b.mu.Unlock()

	conn, _ := newTestConnection(t)
	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "news")

	waitFor(t, 2*time.Second, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.subRetries["news"] != nil
	}, "failed subscribe to schedule a retry")

	// The desired and requested states now match, so this reconcile issues no
	// command. It must leave the pending retry in place.
	b.reconcile("news")
	b.mu.Lock()
	pending := b.subRetries["news"] != nil
	b.mu.Unlock()
	if !pending {
		t.Fatal("no-op reconcile cleared a pending subscription retry")
	}

	b.mu.Lock()
	b.subRetries["news"].next = time.Time{}
	b.mu.Unlock()
	b.retrySubscription("news")

	b.mu.Lock()
	pending = b.subRetries["news"] != nil
	b.mu.Unlock()
	if pending {
		t.Fatal("successful forced retry did not clear the retry state")
	}
}

// tailCheckClient verifies that the broadcaster confirmed the topic
// subscription before the replayer reads the stream tail.
type tailCheckClient struct {
	*redis.Client
	t       *testing.T
	mr      *miniredis.Miniredis
	channel string
}

func (c *tailCheckClient) XRevRangeN(ctx context.Context, stream, start, stop string, count int64) *redis.XMessageSliceCmd {
	c.t.Helper()
	if got := c.mr.PubSubNumSub(c.channel)[c.channel]; got != 1 {
		c.t.Errorf("tail read with %d subscribers on %q, want 1 confirmed subscription", got, c.channel)
	}
	return c.Client.XRevRangeN(ctx, stream, start, stop, count)
}

func TestWithReplay_ConfirmsSubscriptionBeforeTail(t *testing.T) {
	mr := miniredis.RunT(t)
	base := newTestRedisClient(t, mr.Addr())
	const prefix = "confirm:"
	client := &tailCheckClient{
		Client:  base,
		t:       t,
		mr:      mr,
		channel: prefix + "news",
	}
	b := newTestBroadcaster(t, client, Config{InstanceID: "sub", ChannelPrefix: prefix})
	r := NewReplayer(client, ReplayerConfig{StreamKey: "confirm-events", MaxLen: -1, Topic: "news"})
	r.Store(zsse.Event{Data: []byte("one")})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, "0-0")
	rec := newSyncRecorder()
	stream, err := b.WithReplay(rec, req, r, "news")
	if err != nil {
		t.Fatalf("WithReplay: %v", err)
	}
	_ = stream.Close()
}

func TestWithReplay_InvalidLastEventID(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "sub"})
	r := NewReplayer(newTestRedisClient(t, mr.Addr()))

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, "not-an-id")
	rec := newSyncRecorder()
	if _, err := b.WithReplay(rec, req, r); err == nil {
		t.Fatal("WithReplay accepted an invalid Last-Event-ID")
	} else if !strings.Contains(err.Error(), "invalid Last-Event-ID") {
		t.Fatalf("WithReplay error = %v, want invalid Last-Event-ID", err)
	}
	if rec.status != 0 {
		t.Fatalf("response status = %d, want no committed response", rec.status)
	}
}

type blockingReplayer struct {
	entered chan struct{}
	release chan struct{}
}

func (r *blockingReplayer) Store(event zsse.Event) zsse.Event { return event }

func (r *blockingReplayer) Replay(string, func(zsse.Event) error) (int, error) {
	close(r.entered)
	<-r.release
	return 0, nil
}

func TestWithReplay_MaxConcurrentReplays(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		InstanceID:           "limited",
		MaxConcurrentReplays: 1,
		SubscribeTimeout:     -1,
	})
	replayer := &blockingReplayer{entered: make(chan struct{}), release: make(chan struct{})}

	firstDone := make(chan error, 1)
	go func() {
		req := httptest.NewRequest(http.MethodGet, "/events", nil)
		req.Header.Set(httpx.HeaderLastEventId, "1-0")
		rec := newSyncRecorder()
		stream, err := b.WithReplay(rec, req, replayer)
		if err == nil {
			_ = stream.Close()
		}
		firstDone <- err
	}()

	select {
	case <-replayer.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first replay did not start")
	}

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, "1-0")
	rec := newSyncRecorder()
	if _, err := b.WithReplay(rec, req, replayer); err == nil {
		t.Fatal("second replay was not rejected")
	} else if !strings.Contains(err.Error(), "too many concurrent replays") {
		t.Fatalf("second replay error = %v, want concurrent replay limit", err)
	}

	close(replayer.release)
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("first replay: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first replay did not finish")
	}
}

type oversizedReplayer struct{}

func (oversizedReplayer) Store(event zsse.Event) zsse.Event { return event }

func (oversizedReplayer) Replay(_ string, send func(zsse.Event) error) (int, error) {
	return 0, send(zsse.Event{Data: bytes.Repeat([]byte("x"), 1024)})
}

func TestWithReplay_RejectsOversizedReplayEvent(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		InstanceID:    "oversized",
		MaxEventBytes: 64,
	})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, "1-0")
	rec := newSyncRecorder()
	if _, err := b.WithReplay(rec, req, oversizedReplayer{}); err == nil {
		t.Fatal("WithReplay accepted an oversized replayed event")
	} else if !strings.Contains(err.Error(), "exceeding MaxEventBytes") {
		t.Fatalf("WithReplay error = %v, want MaxEventBytes rejection", err)
	}
}

type blockingConn struct {
	entered   chan struct{}
	release   chan struct{}
	done      chan struct{}
	sendOnce  sync.Once
	closeOnce sync.Once
}

func newBlockingConn() *blockingConn {
	return &blockingConn{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		done:    make(chan struct{}),
	}
}

func (c *blockingConn) Send(zsse.Event) error {
	c.sendOnce.Do(func() { close(c.entered) })
	<-c.release
	return nil
}

func (c *blockingConn) SendComment(string) error     { return nil }
func (c *blockingConn) SetRetry(time.Duration) error { return nil }
func (c *blockingConn) Done() <-chan struct{}        { return c.done }

func (c *blockingConn) Close() error {
	c.closeOnce.Do(func() {
		close(c.done)
		close(c.release)
	})
	return nil
}

func TestBroadcast_QueueOverflowDropsWithoutBlockingReader(t *testing.T) {
	mr := miniredis.RunT(t)
	pub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "pub"})
	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		InstanceID:       "sub",
		MessageQueueSize: 1,
	})

	conn := newBlockingConn()
	t.Cleanup(func() { _ = conn.Close() })
	sub.Register(context.Background(), conn)
	sub.Subscribe(context.Background(), conn, "news")
	waitForSubscribers(t, mr, sub.channel("news"), 1)

	pub.BroadcastTo(context.Background(), "news", zsse.Event{Data: []byte("first")})
	select {
	case <-conn.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("dispatcher did not start the blocking write")
	}

	pub.BroadcastTo(context.Background(), "news", zsse.Event{Data: []byte("second")})
	pub.BroadcastTo(context.Background(), "news", zsse.Event{Data: []byte("third")})

	waitFor(t, 2*time.Second, func() bool {
		return sub.Stats().Dropped >= 1
	}, "queue overflow to drop a message")

	_ = conn.Close()
}
