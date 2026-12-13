package sse

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	zsse "go.zerohttp.dev/zerohttp/v2/sse"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestRedisClient(t *testing.T, addr string) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func newTestBroadcaster(t *testing.T, client Client, cfg ...Config) *Broadcaster {
	t.Helper()
	b := New(client, cfg...)
	t.Cleanup(func() { _ = b.Close() })
	return b
}

// syncRecorder is a ResponseWriter whose body can be read while the SSE
// broadcaster writes to it.
type syncRecorder struct {
	mu     sync.Mutex
	header http.Header
	body   bytes.Buffer
	status int
}

func newSyncRecorder() *syncRecorder {
	return &syncRecorder{header: make(http.Header)}
}

func (r *syncRecorder) Header() http.Header { return r.header }

func (r *syncRecorder) WriteHeader(status int) {
	r.mu.Lock()
	r.status = status
	r.mu.Unlock()
}

func (r *syncRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.body.Write(p)
}

func (r *syncRecorder) Flush() {}

func (r *syncRecorder) SetWriteDeadline(time.Time) error { return nil }

func (r *syncRecorder) BodyString() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.body.String()
}

func newTestConnection(t *testing.T) (*zsse.SSE, *syncRecorder) {
	t.Helper()
	rec := newSyncRecorder()
	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	conn, err := zsse.New(rec, req)
	if err != nil {
		t.Fatalf("sse.New: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, rec
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out: %s", msg)
}

func waitForSubscribers(t *testing.T, mr *miniredis.Miniredis, channel string, want int) {
	t.Helper()
	waitFor(t, 2*time.Second, func() bool {
		return mr.PubSubNumSub(channel)[channel] == want
	}, "waiting for redis subscribers on "+channel)
}

func TestNew_Defaults(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	if b.prefix != DefaultConfig.ChannelPrefix {
		t.Fatalf("prefix = %q, want %q", b.prefix, DefaultConfig.ChannelPrefix)
	}
	if b.instanceID == "" {
		t.Fatal("instance ID is empty")
	}
	if b.publishTimeout != DefaultConfig.PublishTimeout {
		t.Fatalf("publish timeout = %v, want %v", b.publishTimeout, DefaultConfig.PublishTimeout)
	}
	if b.maxEventBytes != DefaultConfig.MaxEventBytes {
		t.Fatalf("max event bytes = %d, want %d", b.maxEventBytes, DefaultConfig.MaxEventBytes)
	}
	waitForSubscribers(t, mr, b.channel(""), 1)
}

func TestNew_ConfigOverrides(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		ChannelPrefix:  "custom:",
		InstanceID:     "instance-1",
		PublishTimeout: 2 * time.Second,
		MaxEventBytes:  1234,
	})

	if b.prefix != "custom:" {
		t.Fatalf("prefix = %q, want custom:", b.prefix)
	}
	if b.instanceID != "instance-1" {
		t.Fatalf("instance ID = %q, want instance-1", b.instanceID)
	}
	if b.publishTimeout != 2*time.Second {
		t.Fatalf("publish timeout = %v, want 2s", b.publishTimeout)
	}
	if b.maxEventBytes != 1234 {
		t.Fatalf("max event bytes = %d, want 1234", b.maxEventBytes)
	}
	waitForSubscribers(t, mr, b.channel(""), 1)
}

func TestBroadcastTo_CrossInstance(t *testing.T) {
	mr := miniredis.RunT(t)
	a := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "a"})
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "b"})

	conn, rec := newTestConnection(t)
	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "news")
	waitForSubscribers(t, mr, b.channel("news"), 1)

	a.BroadcastTo(context.Background(), "news", zsse.Event{
		Name: "news",
		Data: []byte("hello"),
	})

	waitFor(t, 2*time.Second, func() bool {
		return strings.Contains(rec.BodyString(), "data: hello")
	}, "remote event delivery")
	if got := a.Stats().Published; got != 1 {
		t.Fatalf("publisher Published = %d, want 1", got)
	}
	if got := b.Stats().Received; got != 1 {
		t.Fatalf("subscriber Received = %d, want 1", got)
	}
}

func TestBroadcast_CrossInstance(t *testing.T) {
	mr := miniredis.RunT(t)
	a := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "a"})
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "b"})
	// Both broadcasters subscribe to the same global channel.
	waitForSubscribers(t, mr, b.channel(""), 2)

	conn, rec := newTestConnection(t)
	b.Register(context.Background(), conn)

	a.Broadcast(context.Background(), zsse.Event{
		Name: "all",
		Data: []byte("everyone"),
	})

	waitFor(t, 2*time.Second, func() bool {
		return strings.Contains(rec.BodyString(), "data: everyone")
	}, "remote global broadcast delivery")
}

func TestBroadcastTo_SelfDeliveryIsNotDuplicated(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "self"})

	conn, rec := newTestConnection(t)
	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "news")
	waitForSubscribers(t, mr, b.channel("news"), 1)

	b.BroadcastTo(context.Background(), "news", zsse.Event{
		Name: "news",
		Data: []byte("once"),
	})

	waitFor(t, 2*time.Second, func() bool {
		return strings.Contains(rec.BodyString(), "data: once")
	}, "local event delivery")

	// Publish after the self event on the same channel. Redis preserves
	// channel message order, so receiving this marker proves the self echo was
	// already consumed and skipped.
	other := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "other"})
	other.BroadcastTo(context.Background(), "news", zsse.Event{Data: []byte("marker")})
	waitFor(t, 2*time.Second, func() bool {
		return strings.Contains(rec.BodyString(), "data: marker")
	}, "remote marker delivery")

	if got := strings.Count(rec.BodyString(), "data: once"); got != 1 {
		t.Fatalf("event delivered %d times, want 1", got)
	}
	if got := b.Stats().Published; got != 1 {
		t.Fatalf("Published = %d, want 1", got)
	}
	if got := b.Stats().Received; got != 1 {
		t.Fatalf("Received = %d, want 1 for the remote marker only", got)
	}
}

func TestSubscribe_DuplicateIsIdempotent(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "b"})

	conn, _ := newTestConnection(t)
	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "dup")
	b.Subscribe(context.Background(), conn, "dup")

	if got := b.TopicCount("dup"); got != 1 {
		t.Fatalf("local topic count = %d, want 1", got)
	}
	if got := b.topicSubs["dup"]; got != 1 {
		t.Fatalf("redis topic refcount = %d, want 1", got)
	}
	waitForSubscribers(t, mr, b.channel("dup"), 1)

	// The local hub stores topic membership as a set, so one unsubscribe
	// removes the connection even after duplicate subscribes.
	b.Unsubscribe(context.Background(), conn, "dup")
	if _, ok := b.topicSubs["dup"]; ok {
		t.Fatal("redis topic refcount was not removed")
	}
	if got := b.TopicCount("dup"); got != 0 {
		t.Fatalf("local topic count after unsubscribe = %d, want 0", got)
	}
	waitForSubscribers(t, mr, b.channel("dup"), 0)

	// A second unsubscribe is a no-op and must not underflow anything.
	b.Unsubscribe(context.Background(), conn, "dup")
	if len(b.topicSubs) != 0 {
		t.Fatalf("topic refcounts = %v, want empty", b.topicSubs)
	}
}

func TestUnsubscribe_UnknownTopicDoesNotUnderflow(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	conn, _ := newTestConnection(t)
	b.Unsubscribe(context.Background(), conn, "missing")
	b.Unregister(context.Background(), conn)

	if len(b.topicSubs) != 0 {
		t.Fatalf("topic refcounts = %v, want empty", b.topicSubs)
	}
	if len(b.connTopics) != 0 {
		t.Fatalf("connection topics = %v, want empty", b.connTopics)
	}
}

func TestUnregister_CleansTopicSubscriptions(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	conn, _ := newTestConnection(t)
	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "one")
	b.Subscribe(context.Background(), conn, "two")
	waitForSubscribers(t, mr, b.channel("one"), 1)
	waitForSubscribers(t, mr, b.channel("two"), 1)

	b.Unregister(context.Background(), conn)

	if got := b.TopicCount("one"); got != 0 {
		t.Fatalf("local topic count = %d, want 0", got)
	}
	if len(b.connTopics) != 0 {
		t.Fatalf("connection topics = %v, want empty", b.connTopics)
	}
	if len(b.topicSubs) != 0 {
		t.Fatalf("topic refcounts = %v, want empty", b.topicSubs)
	}
	waitForSubscribers(t, mr, b.channel("one"), 0)
	waitForSubscribers(t, mr, b.channel("two"), 0)
}

func TestSubscribeRequiresRegister(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	conn, _ := newTestConnection(t)
	b.Subscribe(context.Background(), conn, "early")
	if got := b.TopicCount("early"); got != 0 {
		t.Fatalf("local topic count = %d, want 0 before Register", got)
	}
	if len(b.connTopics) != 0 || len(b.topicSubs) != 0 {
		t.Fatal("unregistered Subscribe was tracked")
	}

	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "early")
	waitForSubscribers(t, mr, b.channel("early"), 1)

	b.Unregister(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "early")
	if got := b.TopicCount("early"); got != 0 {
		t.Fatalf("local topic count = %d, want 0 after Unregister", got)
	}
	waitForSubscribers(t, mr, b.channel("early"), 0)
}

func TestConnectionCount(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	one, _ := newTestConnection(t)
	two, _ := newTestConnection(t)
	b.Register(context.Background(), one)
	b.Register(context.Background(), two)

	if got := b.ConnectionCount(); got != 2 {
		t.Fatalf("ConnectionCount = %d, want 2", got)
	}
}

func TestRegister_DuplicateIsIdempotent(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))
	conn, _ := newTestConnection(t)

	b.Register(context.Background(), conn)
	b.Register(context.Background(), conn)
	if got := b.ConnectionCount(); got != 1 {
		t.Fatalf("ConnectionCount = %d, want 1 after duplicate Register", got)
	}
	if got := b.hub.ConnectionCount(); got != 1 {
		t.Fatalf("hub ConnectionCount = %d, want 1 after duplicate Register", got)
	}

	b.Unregister(context.Background(), conn)
	if got := b.ConnectionCount(); got != 0 {
		t.Fatalf("ConnectionCount = %d, want 0 after one Unregister", got)
	}
}

func TestSubscribeEmptyTopicIsLocalOnly(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))
	conn, _ := newTestConnection(t)
	b.Register(context.Background(), conn)

	b.Subscribe(context.Background(), conn, "")
	if got := b.TopicCount(""); got != 1 {
		t.Fatalf("local topic count = %d, want 1", got)
	}
	if len(b.connTopics) != 0 || len(b.topicSubs) != 0 {
		t.Fatal("empty topic was tracked for Redis")
	}

	b.Unsubscribe(context.Background(), conn, "")
	if got := b.TopicCount(""); got != 0 {
		t.Fatalf("local topic count after unsubscribe = %d, want 0", got)
	}

	// Unregistration must also clear a local-only empty-topic subscription.
	b.Subscribe(context.Background(), conn, "")
	b.hub.Unregister(context.Background(), conn)
	if got := b.TopicCount(""); got != 0 {
		t.Fatalf("local topic count after unregister = %d, want 0", got)
	}
}

func TestRegisterAndSubscribeAfterCloseAreIgnored(t *testing.T) {
	mr := miniredis.RunT(t)
	b := New(newTestRedisClient(t, mr.Addr()))
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	conn, _ := newTestConnection(t)
	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "after")
	if len(b.conns) != 0 {
		t.Fatalf("connections = %d, want 0 after Close", len(b.conns))
	}
	if got := b.ConnectionCount(); got != 0 {
		t.Fatalf("hub connection count = %d, want 0 after Close", got)
	}
	if got := b.TopicCount("after"); got != 0 {
		t.Fatalf("local topic count = %d, want 0 after Close", got)
	}
	if len(b.connTopics) != 0 || len(b.topicSubs) != 0 {
		t.Fatal("subscription was tracked after Close")
	}
}

type flakySubOps struct {
	mu          sync.Mutex
	subscribeFn int
	failUntil   int
}

func (f *flakySubOps) Subscribe(context.Context, ...string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.subscribeFn++
	if f.subscribeFn <= f.failUntil {
		return errors.New("subscribe failed")
	}
	return nil
}

func (f *flakySubOps) Unsubscribe(context.Context, ...string) error { return nil }

func (f *flakySubOps) subscribes() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.subscribeFn
}

func TestReconcile_RetriesFailedSubscribe(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))
	fake := &flakySubOps{failUntil: 1}
	b.mu.Lock()
	b.subOps = fake
	b.mu.Unlock()

	conn, _ := newTestConnection(t)
	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "retry")

	waitFor(t, 5*time.Second, func() bool {
		return fake.subscribes() >= 2
	}, "failed subscribe retry")

	waitFor(t, 2*time.Second, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return len(b.subRetries) == 0
	}, "retry state to clear after success")

	// The connection is not actually subscribed through Redis in this test,
	// but the reconciler must consider the topic applied.
	b.mu.Lock()
	applied := b.appliedSubs["retry"]
	b.mu.Unlock()
	if !applied {
		t.Fatal("topic was not recorded as applied after retry")
	}
}

func TestUnsubscribeUntrackedTopic(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))
	conn, _ := newTestConnection(t)
	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "known")

	b.Unsubscribe(context.Background(), conn, "other")

	if got := b.TopicCount("known"); got != 1 {
		t.Fatalf("local topic count = %d, want 1", got)
	}
	if got := b.topicSubs["known"]; got != 1 {
		t.Fatalf("redis topic refcount = %d, want 1", got)
	}
}

func TestReport(t *testing.T) {
	b := &Broadcaster{}
	b.report(nil)
	b.report(errors.New("ignored"))

	var got error
	b.onError = func(err error) { got = err }
	want := errors.New("reported")
	b.report(want)
	if !errors.Is(got, want) {
		t.Fatalf("reported error = %v, want %v", got, want)
	}
}

func TestRun_ExitsWhenSubscriptionCloses(t *testing.T) {
	mr := miniredis.RunT(t)
	b := New(newTestRedisClient(t, mr.Addr()))

	if err := b.pubsub.Close(); err != nil {
		t.Fatalf("PubSub.Close: %v", err)
	}
	select {
	case <-b.done:
	case <-time.After(2 * time.Second):
		t.Fatal("subscriber goroutine did not exit after PubSub close")
	}
	if got := b.Stats().ChannelCloses; got != 1 {
		t.Fatalf("ChannelCloses = %d, want 1", got)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestSubscriptionErrorsAreReported(t *testing.T) {
	mr := miniredis.RunT(t)
	var errs atomic.Int32
	b := New(newTestRedisClient(t, mr.Addr()), Config{
		OnError: func(error) { errs.Add(1) },
	})
	t.Cleanup(func() { _ = b.Close() })

	conn, _ := newTestConnection(t)
	b.Register(context.Background(), conn)

	// Closing the PubSub makes subsequent subscribe and unsubscribe calls
	// fail, exercising the error-reporting branches.
	if err := b.pubsub.Close(); err != nil {
		t.Fatalf("PubSub.Close: %v", err)
	}
	<-b.done

	b.Subscribe(context.Background(), conn, "x")
	b.Unsubscribe(context.Background(), conn, "x")
	b.Subscribe(context.Background(), conn, "y")
	b.Unregister(context.Background(), conn)

	waitFor(t, 2*time.Second, func() bool {
		// Two failed SUBSCRIBE reconciles plus the unexpected channel close.
		// The unsubscribe reconciles are already satisfied because the failed
		// subscribe left the applied state unchanged.
		return errs.Load() >= 3
	}, "subscription errors to be reported")
}

func TestClose_ClosesLocalConnections(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	conn, _ := newTestConnection(t)
	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "closed")

	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := b.ConnectionCount(); got != 0 {
		t.Fatalf("ConnectionCount = %d, want 0 after Close", got)
	}
	if err := conn.Send(zsse.Event{Data: []byte("x")}); err == nil {
		t.Fatal("local connection remained open after Close")
	}
}

func TestBroadcastAfterCloseIsIgnored(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	before := b.Stats()
	_, rec := newTestConnection(t)
	b.Broadcast(context.Background(), zsse.Event{Data: []byte("global")})
	b.BroadcastTo(context.Background(), "news", zsse.Event{Data: []byte("topic")})
	if rec.BodyString() != "" {
		t.Fatalf("connection received an event after Close: %q", rec.BodyString())
	}
	if got := b.Stats(); got != before {
		t.Fatalf("Stats changed after Close: %+v -> %+v", before, got)
	}
}

func TestOnErrorPanicIsRecovered(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		InstanceID: "panic",
		OnError:    func(error) { panic("boom") },
	})

	conn, rec := newTestConnection(t)
	b.Register(context.Background(), conn)

	if err := b.client.Publish(context.Background(), b.channel(""), "not-json").Err(); err != nil {
		t.Fatalf("Publish malformed event: %v", err)
	}

	data, err := json.Marshal(wireMessage{InstanceID: "remote", Event: zsse.Event{Data: []byte("after-panic")}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := b.client.Publish(context.Background(), b.channel(""), data).Err(); err != nil {
		t.Fatalf("Publish event: %v", err)
	}

	waitFor(t, 2*time.Second, func() bool {
		return strings.Contains(rec.BodyString(), "data: after-panic")
	}, "subscriber loop survived a panicking OnError")
}

func TestClose_IsIdempotent(t *testing.T) {
	mr := miniredis.RunT(t)
	b := New(newTestRedisClient(t, mr.Addr()))

	if err := b.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	select {
	case <-b.done:
	case <-time.After(2 * time.Second):
		t.Fatal("subscriber goroutine did not exit")
	}
}

type failPublishClient struct {
	Client
}

func (failPublishClient) Publish(context.Context, string, any) *redis.IntCmd {
	return redis.NewIntResult(0, errors.New("publish failed"))
}

func TestBroadcast_ReportsPublishError(t *testing.T) {
	mr := miniredis.RunT(t)
	errs := make(chan error, 1)
	b := newTestBroadcaster(t,
		failPublishClient{Client: newTestRedisClient(t, mr.Addr())},
		Config{OnError: func(err error) {
			select {
			case errs <- err:
			default:
			}
		}},
	)

	b.Broadcast(context.Background(), zsse.Event{Data: []byte("hello")})

	select {
	case err := <-errs:
		if !strings.Contains(err.Error(), "publish failed") {
			t.Fatalf("error = %v, want publish failure", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for publish error")
	}
}

func TestHandle_ReportsMalformedMessage(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newTestRedisClient(t, mr.Addr())
	errs := make(chan error, 1)
	b := newTestBroadcaster(t, client, Config{
		InstanceID: "b",
		OnError: func(err error) {
			select {
			case errs <- err:
			default:
			}
		},
	})
	waitForSubscribers(t, mr, b.channel(""), 1)

	if err := client.Publish(context.Background(), b.channel(""), "not-json").Err(); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case err := <-errs:
		if !strings.Contains(err.Error(), "decode message") {
			t.Fatalf("error = %v, want decode error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for decode error")
	}
	if got := b.Stats().DecodeErrors; got != 1 {
		t.Fatalf("DecodeErrors = %d, want 1", got)
	}
	if got := b.Stats().Received; got != 0 {
		t.Fatalf("Received = %d, want 0", got)
	}
}

// errorWriter fails every write, simulating a connection that the hub must
// unregister during a broadcast.
type errorWriter struct {
	header http.Header
}

func (w *errorWriter) Header() http.Header { return w.header }

func (w *errorWriter) WriteHeader(int) {}

func (w *errorWriter) Write([]byte) (int, error) {
	return 0, errors.New("write failed")
}

func (w *errorWriter) Flush() {}

func newFailingConnection(t *testing.T) *zsse.SSE {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	conn, err := zsse.New(&errorWriter{header: make(http.Header)}, req)
	if err != nil {
		t.Fatalf("sse.New: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestHubUnregister_CleansTopicSubscriptions(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	conn, _ := newTestConnection(t)
	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "hook")
	waitForSubscribers(t, mr, b.channel("hook"), 1)

	// Bypass Broadcaster.Unregister to prove the hub hook does the cleanup.
	b.hub.Unregister(context.Background(), conn)

	if got := b.ConnectionCount(); got != 0 {
		t.Fatalf("ConnectionCount = %d, want 0", got)
	}
	if len(b.connTopics) != 0 {
		t.Fatalf("connection topics = %v, want empty", b.connTopics)
	}
	if len(b.topicSubs) != 0 {
		t.Fatalf("topic refcounts = %v, want empty", b.topicSubs)
	}
	waitForSubscribers(t, mr, b.channel("hook"), 0)

	// A Subscribe that arrives after the hub removed the connection must not
	// re-add it or resurrect the Redis subscription.
	b.Subscribe(context.Background(), conn, "late")
	if got := b.TopicCount("late"); got != 0 {
		t.Fatalf("late Subscribe re-added the connection to topic, count = %d", got)
	}
	if len(b.connTopics) != 0 {
		t.Fatalf("late Subscribe tracked topics: %v", b.connTopics)
	}
	waitForSubscribers(t, mr, b.channel("late"), 0)
}

func TestHubFailure_CleansTopicSubscriptions(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	conn := newFailingConnection(t)
	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "failed")
	waitForSubscribers(t, mr, b.channel("failed"), 1)

	// A failed local write makes the hub unregister the connection internally.
	b.hub.BroadcastTo(context.Background(), "failed", zsse.Event{Data: []byte("x")})

	if got := b.ConnectionCount(); got != 0 {
		t.Fatalf("ConnectionCount = %d, want 0 after failed broadcast", got)
	}
	if len(b.connTopics) != 0 {
		t.Fatalf("connection topics = %v, want empty", b.connTopics)
	}
	if len(b.topicSubs) != 0 {
		t.Fatalf("topic refcounts = %v, want empty", b.topicSubs)
	}
	waitForSubscribers(t, mr, b.channel("failed"), 0)
}

func TestBroadcast_ReportsUnexpectedChannelClose(t *testing.T) {
	mr := miniredis.RunT(t)
	errs := make(chan error, 1)
	b := New(newTestRedisClient(t, mr.Addr()), Config{
		OnError: func(err error) {
			select {
			case errs <- err:
			default:
			}
		},
	})
	t.Cleanup(func() { _ = b.Close() })

	if err := b.pubsub.Close(); err != nil {
		t.Fatalf("PubSub.Close: %v", err)
	}
	select {
	case <-b.done:
	case <-time.After(2 * time.Second):
		t.Fatal("subscriber goroutine did not exit")
	}

	select {
	case err := <-errs:
		if !strings.Contains(err.Error(), "closed unexpectedly") {
			t.Fatalf("error = %v, want unexpected channel close", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for channel close error")
	}
	if got := b.Stats().ChannelCloses; got != 1 {
		t.Fatalf("ChannelCloses = %d, want 1", got)
	}
}

func TestBroadcast_SizeLimit(t *testing.T) {
	mr := miniredis.RunT(t)
	errs := make(chan error, 1)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		MaxEventBytes: 64,
		OnError: func(err error) {
			select {
			case errs <- err:
			default:
			}
		},
	})

	conn, rec := newTestConnection(t)
	b.Register(context.Background(), conn)

	b.Broadcast(context.Background(), zsse.Event{Data: []byte(strings.Repeat("x", 256))})

	select {
	case err := <-errs:
		if !strings.Contains(err.Error(), "MaxEventBytes") {
			t.Fatalf("error = %v, want size limit error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for size limit error")
	}
	if strings.Contains(rec.BodyString(), "xxx") {
		t.Fatal("oversized event was delivered locally")
	}
	stats := b.Stats()
	if stats.Dropped != 1 {
		t.Fatalf("Dropped = %d, want 1", stats.Dropped)
	}
	if stats.Published != 0 {
		t.Fatalf("Published = %d, want 0", stats.Published)
	}
}

func TestBroadcast_SizeLimitDisabled(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{MaxEventBytes: -1})

	conn, rec := newTestConnection(t)
	b.Register(context.Background(), conn)

	b.Broadcast(context.Background(), zsse.Event{Data: []byte(strings.Repeat("x", 4096))})

	waitFor(t, 2*time.Second, func() bool {
		return strings.Contains(rec.BodyString(), "xxxx")
	}, "oversized event delivery with the limit disabled")
	if got := b.Stats().Dropped; got != 0 {
		t.Fatalf("Dropped = %d, want 0", got)
	}
	if got := b.Stats().Published; got != 1 {
		t.Fatalf("Published = %d, want 1", got)
	}
}

type blockingPublishClient struct {
	Client
}

func (blockingPublishClient) Publish(ctx context.Context, _ string, _ any) *redis.IntCmd {
	<-ctx.Done()
	return redis.NewIntResult(0, ctx.Err())
}

func TestBroadcast_PublishTimeout(t *testing.T) {
	mr := miniredis.RunT(t)
	errs := make(chan error, 1)
	b := newTestBroadcaster(t,
		blockingPublishClient{Client: newTestRedisClient(t, mr.Addr())},
		Config{
			PublishTimeout: 25 * time.Millisecond,
			OnError: func(err error) {
				select {
				case errs <- err:
				default:
				}
			},
		},
	)

	start := time.Now()
	b.Broadcast(context.Background(), zsse.Event{Data: []byte("hello")})
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Broadcast took %v, publish timeout was not enforced", elapsed)
	}

	select {
	case err := <-errs:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("error = %v, want deadline exceeded", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for publish timeout error")
	}
	if got := b.Stats().PublishErrors; got != 1 {
		t.Fatalf("PublishErrors = %d, want 1", got)
	}
}

func TestHandle_DropsOversizedMessage(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newTestRedisClient(t, mr.Addr())
	errs := make(chan error, 1)
	b := newTestBroadcaster(t, client, Config{
		InstanceID:    "b",
		MaxEventBytes: 128,
		OnError: func(err error) {
			select {
			case errs <- err:
			default:
			}
		},
	})
	waitForSubscribers(t, mr, b.channel(""), 1)

	data, err := json.Marshal(wireMessage{
		InstanceID: "a",
		Event:      zsse.Event{Data: bytes.Repeat([]byte("x"), 1024)},
	})
	if err != nil {
		t.Fatalf("marshal wire message: %v", err)
	}
	if err := client.Publish(context.Background(), b.channel(""), data).Err(); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case err := <-errs:
		if !strings.Contains(err.Error(), "MaxEventBytes") {
			t.Fatalf("error = %v, want size limit error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for size limit error")
	}
	stats := b.Stats()
	if stats.Dropped != 1 {
		t.Fatalf("Dropped = %d, want 1", stats.Dropped)
	}
	if stats.Received != 0 {
		t.Fatalf("Received = %d, want 0", stats.Received)
	}
}

func TestHandle_OversizedPayloadIsNotDecoded(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newTestRedisClient(t, mr.Addr())
	errs := make(chan error, 1)
	b := newTestBroadcaster(t, client, Config{
		InstanceID:    "b",
		MaxEventBytes: 64,
		OnError: func(err error) {
			select {
			case errs <- err:
			default:
			}
		},
	})
	waitForSubscribers(t, mr, b.channel(""), 1)

	// Invalid JSON, but over the limit: it must be rejected without decoding.
	if err := client.Publish(context.Background(), b.channel(""), strings.Repeat("x", 128)).Err(); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case err := <-errs:
		if !strings.Contains(err.Error(), "MaxEventBytes") {
			t.Fatalf("error = %v, want size limit error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for size limit error")
	}
	stats := b.Stats()
	if stats.Dropped != 1 {
		t.Fatalf("Dropped = %d, want 1", stats.Dropped)
	}
	if stats.DecodeErrors != 0 {
		t.Fatalf("DecodeErrors = %d, want 0; oversized payload was decoded", stats.DecodeErrors)
	}
}

func TestHandle_RejectsTopicChannelMismatch(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newTestRedisClient(t, mr.Addr())
	errs := make(chan error, 1)
	b := newTestBroadcaster(t, client, Config{
		InstanceID: "b",
		OnError: func(err error) {
			select {
			case errs <- err:
			default:
			}
		},
	})

	conn, rec := newTestConnection(t)
	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "news")
	waitForSubscribers(t, mr, b.channel("news"), 1)

	// An empty topic on the news channel would otherwise be treated as a
	// global broadcast and reach every connection.
	data, err := json.Marshal(wireMessage{
		InstanceID: "a",
		Event:      zsse.Event{Data: []byte("mismatch")},
	})
	if err != nil {
		t.Fatalf("marshal wire message: %v", err)
	}
	if err := client.Publish(context.Background(), b.channel("news"), data).Err(); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case err := <-errs:
		if !strings.Contains(err.Error(), "mismatched topic") {
			t.Fatalf("error = %v, want topic mismatch", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for topic mismatch error")
	}
	if strings.Contains(rec.BodyString(), "mismatch") {
		t.Fatal("mismatched message was delivered")
	}
	if got := b.Stats().Dropped; got != 1 {
		t.Fatalf("Dropped = %d, want 1", got)
	}
}

func TestUnsubscribe_KeepsChannelForRemainingSubscriber(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	one, _ := newTestConnection(t)
	two, _ := newTestConnection(t)
	b.Register(context.Background(), one)
	b.Register(context.Background(), two)
	b.Subscribe(context.Background(), one, "shared")
	b.Subscribe(context.Background(), two, "shared")
	waitForSubscribers(t, mr, b.channel("shared"), 1)
	if got := b.topicSubs["shared"]; got != 2 {
		t.Fatalf("topic refcount = %d, want 2", got)
	}

	b.Unsubscribe(context.Background(), one, "shared")
	if got := b.topicSubs["shared"]; got != 1 {
		t.Fatalf("topic refcount after one unsubscribe = %d, want 1", got)
	}
	if got := b.TopicCount("shared"); got != 1 {
		t.Fatalf("local topic count = %d, want 1", got)
	}
	if got := mr.PubSubNumSub(b.channel("shared"))[b.channel("shared")]; got != 1 {
		t.Fatalf("redis subscribers = %d, want 1", got)
	}

	b.Unregister(context.Background(), two)
	waitForSubscribers(t, mr, b.channel("shared"), 0)
	if len(b.topicSubs) != 0 {
		t.Fatalf("topic refcounts = %v, want empty", b.topicSubs)
	}
}

func TestBroadcastTo_EmptyTopicIsGlobal(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	conn, rec := newTestConnection(t)
	b.Register(context.Background(), conn)

	b.BroadcastTo(context.Background(), "", zsse.Event{Data: []byte("everything")})

	waitFor(t, 2*time.Second, func() bool {
		return strings.Contains(rec.BodyString(), "data: everything")
	}, "empty-topic broadcast delivery")
	if got := b.Stats().Published; got != 1 {
		t.Fatalf("Published = %d, want 1", got)
	}
}

func TestSubscribeUnsubscribeConcurrency(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	conn, _ := newTestConnection(t)
	b.Register(context.Background(), conn)

	var wg sync.WaitGroup
	for range 50 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			b.Subscribe(context.Background(), conn, "churn")
		}()
		go func() {
			defer wg.Done()
			b.Unsubscribe(context.Background(), conn, "churn")
		}()
	}
	wg.Wait()

	// Hub membership, tracking, and the applied Redis state must agree even
	// when a Subscribe and Unsubscribe on the same topic race.
	if hub, tracked := b.TopicCount("churn") > 0, b.topicSubs["churn"] > 0; hub != tracked {
		t.Fatalf("hub membership = %v, tracked = %v", hub, tracked)
	}

	// Force a known good state; a corrupted refcount leaves the channel
	// subscribed after the final unsubscribe.
	b.Subscribe(context.Background(), conn, "churn")
	waitForSubscribers(t, mr, b.channel("churn"), 1)
	b.Unsubscribe(context.Background(), conn, "churn")
	waitForSubscribers(t, mr, b.channel("churn"), 0)
	if got := b.TopicCount("churn"); got != 0 {
		t.Fatalf("hub topic count = %d, want 0", got)
	}
	if len(b.topicSubs) != 0 {
		t.Fatalf("topic refcounts = %v, want empty", b.topicSubs)
	}
	if len(b.connTopics) != 0 {
		t.Fatalf("connection topics = %v, want empty", b.connTopics)
	}
}

func TestUnsubscribeSubscribeLinearization(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	conn, _ := newTestConnection(t)
	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "linear")
	waitForSubscribers(t, mr, b.channel("linear"), 1)

	for range 100 {
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			b.Unsubscribe(context.Background(), conn, "linear")
		}()
		go func() {
			defer wg.Done()
			b.Subscribe(context.Background(), conn, "linear")
		}()
		wg.Wait()

		hub := b.TopicCount("linear") > 0
		tracked := b.topicSubs["linear"] > 0
		b.redisMu.Lock()
		applied := b.appliedSubs["linear"]
		b.redisMu.Unlock()
		if hub != tracked || tracked != applied {
			t.Fatalf("hub=%v tracked=%v applied=%v", hub, tracked, applied)
		}
		waitFor(t, 2*time.Second, func() bool {
			subs := mr.PubSubNumSub(b.channel("linear"))[b.channel("linear")]
			return (subs > 0) == tracked
		}, "live Redis subscription state")
	}

	b.Unregister(context.Background(), conn)
	waitForSubscribers(t, mr, b.channel("linear"), 0)
	if len(b.topicSubs) != 0 {
		t.Fatalf("topic refcounts = %v, want empty", b.topicSubs)
	}
}

func TestUnregisterSubscribeRace(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	for range 100 {
		conn, _ := newTestConnection(t)
		b.Register(context.Background(), conn)
		b.Subscribe(context.Background(), conn, "race")

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			b.Unregister(context.Background(), conn)
		}()
		go func() {
			defer wg.Done()
			b.Subscribe(context.Background(), conn, "race")
		}()
		wg.Wait()

		// Unregister is last in this lifecycle by construction: a Subscribe
		// that runs first is cleaned up after it, and one that runs after
		// finds the connection unregistered.
		if _, ok := b.conns[conn]; ok {
			t.Fatal("connection still registered")
		}
		if len(b.connTopics) != 0 {
			t.Fatalf("connection topics = %v, want empty", b.connTopics)
		}
		if len(b.topicSubs) != 0 {
			t.Fatalf("topic refcounts = %v, want empty", b.topicSubs)
		}
		if got := b.TopicCount("race"); got != 0 {
			t.Fatalf("hub topic count = %d, want 0", got)
		}
	}
	waitForSubscribers(t, mr, b.channel("race"), 0)
}

func TestNew_RedisRingClientSingleShard(t *testing.T) {
	mr := miniredis.RunT(t)
	newRing := func() *redis.Ring {
		ring := redis.NewRing(&redis.RingOptions{
			Addrs: map[string]string{"shard": mr.Addr()},
		})
		t.Cleanup(func() { _ = ring.Close() })
		return ring
	}

	sub := newTestBroadcaster(t, newRing(), Config{InstanceID: "sub"})
	pub := newTestBroadcaster(t, newRing(), Config{InstanceID: "pub"})
	waitForSubscribers(t, mr, sub.channel(""), 2)

	conn, rec := newTestConnection(t)
	sub.Register(context.Background(), conn)
	sub.Subscribe(context.Background(), conn, "ring")
	waitForSubscribers(t, mr, sub.channel("ring"), 1)

	pub.BroadcastTo(context.Background(), "ring", zsse.Event{Data: []byte("via-ring")})

	waitFor(t, 2*time.Second, func() bool {
		return strings.Contains(rec.BodyString(), "data: via-ring")
	}, "Redis Ring cross-instance delivery")
}

func TestClose_FromErrorCallback(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newTestRedisClient(t, mr.Addr())
	closed := make(chan struct{})
	var closeOnce sync.Once
	var b *Broadcaster
	b = New(client, Config{
		InstanceID: "close-on-error",
		OnError: func(error) {
			_ = b.Close()
			closeOnce.Do(func() { close(closed) })
		},
	})
	t.Cleanup(func() { _ = b.Close() })
	waitForSubscribers(t, mr, b.channel(""), 1)

	if err := client.Publish(context.Background(), b.channel(""), "not-json").Err(); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("OnError callback did not call Close")
	}
	select {
	case <-b.done:
	case <-time.After(2 * time.Second):
		t.Fatal("subscriber goroutine did not exit after Close from callback")
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close after callback: %v", err)
	}
}

func TestClose_FromHubBroadcastHook(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newTestRedisClient(t, mr.Addr())
	closed := make(chan struct{})
	var closeOnce sync.Once
	var b *Broadcaster
	b = New(client, Config{
		InstanceID: "close-on-broadcast",
		OnBroadcast: func(zsse.Event) {
			_ = b.Close()
			closeOnce.Do(func() { close(closed) })
		},
	})
	t.Cleanup(func() { _ = b.Close() })
	waitForSubscribers(t, mr, b.channel(""), 1)

	data, err := json.Marshal(wireMessage{
		InstanceID: "remote",
		Event:      zsse.Event{Data: []byte("hook")},
	})
	if err != nil {
		t.Fatalf("marshal wire message: %v", err)
	}
	if err := client.Publish(context.Background(), b.channel(""), data).Err(); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("OnBroadcast hook did not call Close")
	}
	select {
	case <-b.done:
	case <-time.After(2 * time.Second):
		t.Fatal("subscriber goroutine did not exit after Close from hook")
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close after hook: %v", err)
	}
}
