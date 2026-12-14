package sse

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"go.zerohttp.dev/zerohttp/v2/httpx"
	zsse "go.zerohttp.dev/zerohttp/v2/sse"

	"github.com/alicebob/miniredis/v2"
)

type replayHook struct {
	inner  zsse.Replayer
	topic  string
	during func()
}

func (r replayHook) Store(event zsse.Event) zsse.Event {
	return r.inner.Store(event)
}

func (r replayHook) Replay(afterID string, send func(zsse.Event) error) (int, error) {
	if r.during != nil {
		r.during()
	}
	return r.inner.Replay(afterID, send)
}

// ReplayTopic forwards the inner replayer's topic scope, so the broadcaster
// scopes duplicate suppression the same way it would without the hook.
func (r replayHook) ReplayTopic() string {
	if r.topic != "" {
		return r.topic
	}
	if scoped, ok := r.inner.(TopicReplayer); ok {
		return scoped.ReplayTopic()
	}
	return ""
}

type failingReplayer struct {
	err error
}

func (f failingReplayer) Store(event zsse.Event) zsse.Event {
	return event
}

func (f failingReplayer) Replay(string, func(zsse.Event) error) (int, error) {
	return 0, f.err
}

type noReplay struct{}

func (noReplay) Store(event zsse.Event) zsse.Event {
	return event
}

func (noReplay) Replay(string, func(zsse.Event) error) (int, error) {
	return 0, nil
}

func TestWithReplay_BuffersLiveEventsDuringReplay(t *testing.T) {
	mr := miniredis.RunT(t)
	replayer := NewReplayer(newTestRedisClient(t, mr.Addr()), ReplayerConfig{
		StreamKey: "replay-gap",
		Topic:     "news",
	})

	alreadySeen := replayer.Store(zsse.Event{Data: []byte("seen")})
	history := replayer.Store(zsse.Event{Data: []byte("history")})

	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "sub"})
	pub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "pub"})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, alreadySeen.ID)
	rec := newSyncRecorder()

	hook := replayHook{inner: replayer, during: func() {
		// A delayed rebroadcast of an event that replay is about to send.
		pub.BroadcastTo(context.Background(), "news", history)
		// A new live event published while replay is running.
		pub.BroadcastTo(context.Background(), "news", zsse.Event{Data: []byte("live")})

		waitFor(t, 2*time.Second, func() bool {
			sub.mu.Lock()
			defer sub.mu.Unlock()
			var buffered int
			for _, buf := range sub.held {
				buffered += len(buf.events)
			}
			return buffered >= 2
		}, "live events buffered during replay")
	}}

	stream, err := sub.WithReplay(rec, req, hook, "news")
	if err != nil {
		t.Fatalf("WithReplay: %v", err)
	}
	defer func() {
		sub.Unregister(context.Background(), stream)
		_ = stream.Close()
	}()

	body := rec.BodyString()
	if got := strings.Count(body, "data: history"); got != 1 {
		t.Fatalf("history delivered %d times, want 1\n%s", got, body)
	}
	if got := strings.Count(body, "data: live"); got != 1 {
		t.Fatalf("live event delivered %d times, want 1\n%s", got, body)
	}
	if strings.Index(body, "data: history") > strings.Index(body, "data: live") {
		t.Fatalf("live event arrived before replayed history\n%s", body)
	}
	if got := sub.TopicCount("news"); got != 1 {
		t.Fatalf("local topic count = %d, want 1 after resume", got)
	}
	if got := sub.ConnectionCount(); got != 1 {
		t.Fatalf("connection count = %d, want 1 after resume", got)
	}
	if got := sub.replayBufferBytes; got != 0 {
		t.Fatalf("replay buffer accounting = %d, want 0", got)
	}
}

func TestWithReplay_CountsIncludeHeldConnection(t *testing.T) {
	mr := miniredis.RunT(t)
	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "sub"})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, "1-0")
	rec := newSyncRecorder()

	checked := false
	hook := replayHook{inner: noReplay{}, topic: "news", during: func() {
		checked = true
		if got := sub.ConnectionCount(); got != 1 {
			t.Fatalf("ConnectionCount during replay = %d, want 1", got)
		}
		if got := sub.TopicCount("news"); got != 1 {
			t.Fatalf("TopicCount during replay = %d, want 1", got)
		}
	}}

	stream, err := sub.WithReplay(rec, req, hook, "news")
	if err != nil {
		t.Fatalf("WithReplay: %v", err)
	}
	defer func() {
		sub.Unregister(context.Background(), stream)
		_ = stream.Close()
	}()
	if !checked {
		t.Fatal("replay hook did not run")
	}
	if got := sub.ConnectionCount(); got != 1 {
		t.Fatalf("ConnectionCount after resume = %d, want 1", got)
	}
}

func TestWithReplay_NoLastEventIDRegistersAndSubscribes(t *testing.T) {
	mr := miniredis.RunT(t)
	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "sub"})
	pub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "pub"})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	rec := newSyncRecorder()
	stream, err := sub.WithReplay(rec, req, NewReplayer(newTestRedisClient(t, mr.Addr())), "news", "sports")
	if err != nil {
		t.Fatalf("WithReplay: %v", err)
	}
	defer func() {
		sub.Unregister(context.Background(), stream)
		_ = stream.Close()
	}()

	if got := sub.ConnectionCount(); got != 1 {
		t.Fatalf("connection count = %d, want 1", got)
	}
	for _, topic := range []string{"news", "sports"} {
		if got := sub.TopicCount(topic); got != 1 {
			t.Fatalf("topic count %q = %d, want 1", topic, got)
		}
	}

	pub.BroadcastTo(context.Background(), "news", zsse.Event{Data: []byte("news-live")})
	pub.BroadcastTo(context.Background(), "sports", zsse.Event{Data: []byte("sports-live")})
	waitFor(t, 2*time.Second, func() bool {
		body := rec.BodyString()
		return strings.Contains(body, "data: news-live") && strings.Contains(body, "data: sports-live")
	}, "live delivery to both topics")
}

func TestWithReplay_BufferOverflowClosesConnection(t *testing.T) {
	mr := miniredis.RunT(t)
	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		InstanceID:           "sub",
		MaxReplayBufferBytes: 256,
	})
	pub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "pub"})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, "1-0")
	rec := newSyncRecorder()

	hook := replayHook{inner: noReplay{}, topic: "news", during: func() {
		pub.BroadcastTo(context.Background(), "news", zsse.Event{
			Data: bytes.Repeat([]byte("x"), 1024),
		})
		waitFor(t, 2*time.Second, func() bool {
			sub.mu.Lock()
			defer sub.mu.Unlock()
			for _, buf := range sub.held {
				if buf.overflow {
					return true
				}
			}
			return false
		}, "replay buffer overflow")
	}}

	_, err := sub.WithReplay(rec, req, hook, "news")
	if err == nil || !strings.Contains(err.Error(), "replay buffer") {
		t.Fatalf("WithReplay error = %v, want replay buffer limit", err)
	}
	if len(sub.conns) != 0 {
		t.Fatalf("connections = %v, want empty", sub.conns)
	}
	if len(sub.held) != 0 {
		t.Fatalf("held connections = %v, want empty", sub.held)
	}
	if len(sub.connTopics) != 0 || len(sub.topicSubs) != 0 {
		t.Fatalf("subscriptions = %v/%v, want empty", sub.connTopics, sub.topicSubs)
	}
	if got := sub.replayBufferBytes; got != 0 {
		t.Fatalf("replay buffer accounting = %d, want 0", got)
	}
	waitForSubscribers(t, mr, sub.channel("news"), 0)
}

func TestWithReplay_PerConnectionBufferOverflow(t *testing.T) {
	mr := miniredis.RunT(t)
	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		InstanceID:                        "sub",
		MaxReplayBufferBytes:              -1,
		MaxReplayBufferBytesPerConnection: 256,
	})
	pub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "pub"})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, "1-0")
	rec := newSyncRecorder()

	hook := replayHook{inner: noReplay{}, topic: "news", during: func() {
		pub.BroadcastTo(context.Background(), "news", zsse.Event{
			Data: bytes.Repeat([]byte("x"), 1024),
		})
		waitFor(t, 2*time.Second, func() bool {
			sub.mu.Lock()
			defer sub.mu.Unlock()
			for _, buf := range sub.held {
				if buf.overflow {
					return true
				}
			}
			return false
		}, "per-connection replay buffer overflow")
	}}

	_, err := sub.WithReplay(rec, req, hook, "news")
	if err == nil || !strings.Contains(err.Error(), "replay buffer") {
		t.Fatalf("WithReplay error = %v, want replay buffer limit", err)
	}
	if len(sub.conns) != 0 || len(sub.held) != 0 || sub.replayBufferBytes != 0 {
		t.Fatalf("replay state was not cleaned up: conns=%v held=%v bytes=%d",
			sub.conns, sub.held, sub.replayBufferBytes)
	}
}

func TestReplayTracker_Bounded(t *testing.T) {
	tracker := newReplayTracker("100-0", defaultReplayDedupIDs, "")
	for i := range 10000 {
		tracker.record(fmt.Sprintf("%d-%d", 101+i, i))
	}
	if tracker.exact != nil {
		t.Fatalf("ordered IDs used a map with %d entries", len(tracker.exact))
	}
	if !tracker.duplicate("50-0") {
		t.Fatal("ID older than the high-water mark was not deduplicated")
	}
	if tracker.duplicate("20000-0") {
		t.Fatal("ID newer than the high-water mark was treated as a duplicate")
	}

	scoped := newReplayTracker("100-0", defaultReplayDedupIDs, "news")
	scoped.record("101-0")
	if !scoped.duplicateTopic("news", "101-0") {
		t.Fatal("replayed scoped ID was not deduplicated")
	}
	if scoped.duplicateTopic("sports", "50-0") {
		t.Fatal("scoped tracker suppressed an ID from another topic")
	}
	if scoped.duplicateTopic("sports", "101-0") {
		t.Fatal("scoped tracker suppressed an exactly replayed ID from another topic")
	}
	// The high-water mark only covers canonical stream IDs at or after the
	// replay's starting ID. Older IDs and IDs without a sequence part use the
	// exact window, so application-assigned numeric IDs are not suppressed.
	if scoped.duplicateTopic("news", "50-0") {
		t.Fatal("scoped high-water mark suppressed an ID older than the replay start")
	}
	if scoped.duplicateTopic("news", "42") {
		t.Fatal("scoped high-water mark suppressed a numeric ID without a sequence")
	}
	if scoped.duplicateTopic("news", "42-0") {
		t.Fatal("scoped high-water mark suppressed an ordered ID older than the replay start")
	}
	if !scoped.duplicateTopic("news", "100-0") {
		t.Fatal("scoped tracker did not match the replay starting ID exactly")
	}
	if !scoped.duplicateTopic("news", "100-5") {
		t.Fatal("scoped high-water mark did not cover an ID between the start and the last replayed ID")
	}
	// Without a topic, the resumed wrapper can only match exact replayed IDs;
	// applying the scoped high-water mark there would drop other topics.
	if scoped.duplicate("50-0") {
		t.Fatal("topic-unknown duplicate check used the scoped high-water mark")
	}
	if !scoped.duplicate("101-0") {
		t.Fatal("topic-unknown duplicate check did not match a replayed ID")
	}

	unordered := newReplayTracker("", defaultReplayDedupIDs, "")
	for i := range defaultReplayDedupIDs + 100 {
		unordered.record(fmt.Sprintf("id-%d", i))
	}
	if len(unordered.exact) > defaultReplayDedupIDs {
		t.Fatalf("unordered IDs retained %d entries, want at most %d", len(unordered.exact), defaultReplayDedupIDs)
	}
	if unordered.duplicate("id-0") {
		t.Fatal("evicted unordered ID was still deduplicated")
	}
	if !unordered.duplicate(fmt.Sprintf("id-%d", defaultReplayDedupIDs+99)) {
		t.Fatal("recent unordered ID was not deduplicated")
	}

	unlimited := newReplayTracker("", -1, "")
	for i := range defaultReplayDedupIDs * 2 {
		unlimited.record(fmt.Sprintf("id-%d", i))
	}
	if !unlimited.duplicate("id-0") {
		t.Fatal("unordered ID was evicted with the limit disabled")
	}
}

func TestWithReplay_UnsupportedWriteDeadline(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	replayer := zsse.NewMemoryReplayer(10, 0)
	replayer.Store(zsse.Event{Data: []byte("history")})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, "0")
	rec := httptest.NewRecorder()

	_, err := b.WithReplay(rec, req, replayer, "news")
	if !errors.Is(err, http.ErrNotSupported) {
		t.Fatalf("WithReplay error = %v, want http.ErrNotSupported", err)
	}
	if len(b.conns) != 0 || len(b.held) != 0 {
		t.Fatalf("replay state was not cleaned up: conns=%v held=%v", b.conns, b.held)
	}
}

func TestWithReplay_DeadlineDisabledAllowsPlainWriter(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		WriteTimeout: -1,
	})

	replayer := zsse.NewMemoryReplayer(10, 0)
	replayer.Store(zsse.Event{Data: []byte("history")})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, "0")
	rec := httptest.NewRecorder()

	stream, err := b.WithReplay(rec, req, replayer, "news")
	if err != nil {
		t.Fatalf("WithReplay: %v", err)
	}
	defer func() {
		b.Unregister(context.Background(), stream)
		_ = stream.Close()
	}()
	if !strings.Contains(rec.Body.String(), "data: history") {
		t.Fatalf("history was not replayed: %q", rec.Body.String())
	}
}

type replayDeadlineWriter struct {
	header   http.Header
	mu       sync.Mutex
	deadline time.Time
}

func newReplayDeadlineWriter() *replayDeadlineWriter {
	return &replayDeadlineWriter{header: make(http.Header)}
}

func (w *replayDeadlineWriter) Header() http.Header { return w.header }

func (w *replayDeadlineWriter) WriteHeader(int) {}

func (w *replayDeadlineWriter) Flush() {}

func (w *replayDeadlineWriter) SetWriteDeadline(deadline time.Time) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.deadline = deadline
	return nil
}

func (w *replayDeadlineWriter) Write([]byte) (int, error) {
	w.mu.Lock()
	deadline := w.deadline
	w.mu.Unlock()
	if deadline.IsZero() {
		return 0, nil
	}
	if wait := time.Until(deadline); wait > 0 {
		time.Sleep(wait)
	}
	return 0, os.ErrDeadlineExceeded
}

func TestWithReplay_WriteDeadline(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		WriteTimeout: 25 * time.Millisecond,
	})

	replayer := zsse.NewMemoryReplayer(10, 0)
	replayer.Store(zsse.Event{Data: []byte("history")})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, "0")
	rec := newReplayDeadlineWriter()

	start := time.Now()
	_, err := b.WithReplay(rec, req, replayer, "news")
	if err == nil {
		t.Fatal("WithReplay succeeded with a blocked writer")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("WithReplay took %v, write deadline was not enforced", elapsed)
	}
	if len(b.conns) != 0 || len(b.held) != 0 {
		t.Fatalf("replay state was not cleaned up: conns=%v held=%v", b.conns, b.held)
	}
}

func TestWithReplay_ErrorCleansUp(t *testing.T) {
	mr := miniredis.RunT(t)
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()))

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, "1-0")
	rec := newSyncRecorder()

	want := errors.New("replay failed")
	_, err := b.WithReplay(rec, req, failingReplayer{err: want}, "news")
	if !errors.Is(err, want) {
		t.Fatalf("WithReplay error = %v, want %v", err, want)
	}

	if len(b.conns) != 0 {
		t.Fatalf("connections = %v, want empty", b.conns)
	}
	if len(b.held) != 0 {
		t.Fatalf("held connections = %v, want empty", b.held)
	}
	if len(b.connTopics) != 0 || len(b.topicSubs) != 0 {
		t.Fatalf("subscriptions = %v/%v, want empty", b.connTopics, b.topicSubs)
	}
	if got := b.replayBufferBytes; got != 0 {
		t.Fatalf("replay buffer accounting = %d, want 0", got)
	}
	waitForSubscribers(t, mr, b.channel("news"), 0)
}

func TestWithReplay_RejectsTopicScopedReplayerMismatch(t *testing.T) {
	mr := miniredis.RunT(t)
	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "sub"})
	replayer := NewReplayer(newTestRedisClient(t, mr.Addr()), ReplayerConfig{
		StreamKey: "scoped",
		Topic:     "news",
	})

	cases := map[string][]string{
		"different live topic": {"sports"},
		"no live topics":       nil,
		"global live topic":    {""},
	}
	for name, topics := range cases {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/events", nil)
			req.Header.Set(httpx.HeaderLastEventId, "1-0")
			rec := httptest.NewRecorder()

			_, err := sub.WithReplay(rec, req, replayer, topics...)
			if err == nil || !strings.Contains(err.Error(), `scoped to topic "news"`) {
				t.Fatalf("WithReplay error = %v, want topic mismatch", err)
			}
			if rec.Body.Len() != 0 || rec.Header().Get(httpx.HeaderContentType) != "" {
				t.Fatalf("mismatch wrote a response: body %q, Content-Type %q",
					rec.Body.String(), rec.Header().Get(httpx.HeaderContentType))
			}
		})
	}

	if got := len(sub.conns); got != 0 {
		t.Fatalf("connections = %d, want 0 after rejected replays", got)
	}
}

func TestWithReplay_AcceptsMatchingTopicScopedReplayer(t *testing.T) {
	mr := miniredis.RunT(t)
	replayer := NewReplayer(newTestRedisClient(t, mr.Addr()), ReplayerConfig{
		StreamKey: "scoped-match",
		Topic:     "news",
	})
	alreadySeen := replayer.Store(zsse.Event{Data: []byte("seen")})
	replayer.Store(zsse.Event{Data: []byte("history")})

	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "sub"})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, alreadySeen.ID)
	rec := newSyncRecorder()

	stream, err := sub.WithReplay(rec, req, replayer, "news")
	if err != nil {
		t.Fatalf("WithReplay: %v", err)
	}
	defer func() {
		sub.Unregister(context.Background(), stream)
		_ = stream.Close()
	}()

	if got := strings.Count(rec.BodyString(), "data: history"); got != 1 {
		t.Fatalf("history delivered %d times, want 1\n%s", got, rec.BodyString())
	}
	if got := sub.TopicCount("news"); got != 1 {
		t.Fatalf("topic count = %d, want 1", got)
	}
}

func TestWithReplay_DeduplicatesRebroadcastAfterResume(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newTestRedisClient(t, mr.Addr())
	replayer := NewReplayer(client, ReplayerConfig{
		StreamKey: "after-resume",
		Topic:     "news",
	})
	alreadySeen := replayer.Store(zsse.Event{Data: []byte("seen")})
	history := replayer.Store(zsse.Event{Data: []byte("history")})

	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "sub"})
	pub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "pub"})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, alreadySeen.ID)
	rec := newSyncRecorder()

	stream, err := sub.WithReplay(rec, req, replayer, "news")
	if err != nil {
		t.Fatalf("WithReplay: %v", err)
	}

	// Replay finished, so a rebroadcast of an already-replayed event would be
	// a duplicate if it arrived through Pub/Sub now. A fresh event published
	// afterwards is the ordering fence that proves the duplicate was handled.
	pub.BroadcastTo(context.Background(), "news", history)
	fresh := replayer.Store(zsse.Event{Data: []byte("after")})
	pub.BroadcastTo(context.Background(), "news", fresh)

	waitFor(t, 2*time.Second, func() bool {
		return strings.Contains(rec.BodyString(), "data: after")
	}, "fresh event after the duplicate")

	body := rec.BodyString()
	if got := strings.Count(body, "data: history"); got != 1 {
		t.Fatalf("history delivered %d times, want 1 after resumed rebroadcast\n%s", got, body)
	}
	if got := strings.Count(body, "data: after"); got != 1 {
		t.Fatalf("fresh event delivered %d times, want 1\n%s", got, body)
	}

	sub.Unregister(context.Background(), stream)
	_ = stream.Close()
	if got := sub.ConnectionCount(); got != 0 {
		t.Fatalf("ConnectionCount = %d, want 0 after unregister", got)
	}
	sub.mu.Lock()
	defer sub.mu.Unlock()
	if len(sub.regWrappers) != 0 || len(sub.wrapperOrigins) != 0 {
		t.Fatalf("wrapper mappings = %d/%d, want empty",
			len(sub.regWrappers), len(sub.wrapperOrigins))
	}
}

// sliceReplayer returns a fixed list of events, ignoring the afterID. It lets
// tests exercise the broadcaster's replay budgets independently of the Redis
// Replayer's own limits.
type sliceReplayer struct {
	events []zsse.Event
}

func (r sliceReplayer) Store(event zsse.Event) zsse.Event { return event }

func (r sliceReplayer) Replay(_ string, send func(zsse.Event) error) (int, error) {
	count := 0
	for _, event := range r.events {
		if err := send(event); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

func TestWithReplay_ReplayEventBudget(t *testing.T) {
	mr := miniredis.RunT(t)
	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		InstanceID:      "budget",
		MaxReplayEvents: 2,
	})
	replayer := sliceReplayer{events: []zsse.Event{
		{ID: "1-0", Data: []byte("one")},
		{ID: "2-0", Data: []byte("two")},
		{ID: "3-0", Data: []byte("three")},
	}}

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, "0-0")
	rec := newSyncRecorder()

	_, err := sub.WithReplay(rec, req, replayer)
	if err == nil || !strings.Contains(err.Error(), "MaxReplayEvents") {
		t.Fatalf("WithReplay error = %v, want MaxReplayEvents limit", err)
	}
	if got := strings.Count(rec.BodyString(), "data: "); got != 2 {
		t.Fatalf("replayed events = %d, want 2\n%s", got, rec.BodyString())
	}
	if len(sub.conns) != 0 || len(sub.held) != 0 {
		t.Fatalf("replay state was not cleaned up: conns=%v held=%v", sub.conns, sub.held)
	}
}

func TestWithReplay_ReplayByteBudget(t *testing.T) {
	mr := miniredis.RunT(t)
	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		InstanceID:                        "budget",
		MaxReplayBufferBytesPerConnection: 400,
	})
	data := bytes.Repeat([]byte("x"), 200)
	replayer := sliceReplayer{events: []zsse.Event{
		{ID: "1-0", Data: data},
		{ID: "2-0", Data: data},
	}}

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, "0-0")
	rec := newSyncRecorder()

	_, err := sub.WithReplay(rec, req, replayer)
	if err == nil || !strings.Contains(err.Error(), "MaxReplayBufferBytesPerConnection") {
		t.Fatalf("WithReplay error = %v, want per-connection byte limit", err)
	}
	if got := strings.Count(rec.BodyString(), "data: "); got != 1 {
		t.Fatalf("replayed events = %d, want 1 before the limit\n%s", got, rec.BodyString())
	}
}

func TestWithReplay_ReplayGlobalByteBudget(t *testing.T) {
	mr := miniredis.RunT(t)
	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		InstanceID:                        "budget",
		MaxReplayBufferBytes:              400,
		MaxReplayBufferBytesPerConnection: -1,
	})
	data := bytes.Repeat([]byte("x"), 200)
	replayer := sliceReplayer{events: []zsse.Event{
		{ID: "1-0", Data: data},
		{ID: "2-0", Data: data},
	}}

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, "0-0")
	rec := newSyncRecorder()

	_, err := sub.WithReplay(rec, req, replayer)
	if err == nil || !strings.Contains(err.Error(), "MaxReplayBufferBytes") {
		t.Fatalf("WithReplay error = %v, want global byte limit", err)
	}
	if sub.replayBytes != 0 {
		t.Fatalf("global replay accounting = %d, want 0 after failure", sub.replayBytes)
	}
}

// TestWithReplay_TopicScopedDedupKeepsSameIDOnOtherTopic verifies that a
// replayed ID is deduplicated only on the topic it was replayed from. A live
// event on another topic, or a global event, may legitimately carry the same
// ID and must still be delivered.
func TestWithReplay_TopicScopedDedupKeepsSameIDOnOtherTopic(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newTestRedisClient(t, mr.Addr())
	replayer := NewReplayer(client, ReplayerConfig{
		StreamKey: "cross-topic-dedup",
		Topic:     "news",
	})
	alreadySeen := replayer.Store(zsse.Event{Data: []byte("seen")})
	history := replayer.Store(zsse.Event{Data: []byte("history")})

	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "sub"})
	pub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "pub"})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, alreadySeen.ID)
	rec := newSyncRecorder()

	stream, err := sub.WithReplay(rec, req, replayer, "news", "sports")
	if err != nil {
		t.Fatalf("WithReplay: %v", err)
	}
	defer func() {
		sub.Unregister(context.Background(), stream)
		_ = stream.Close()
	}()

	// Both events reuse the ID of the replayed news event. Neither was part of
	// the scoped replay, so both must be delivered.
	pub.BroadcastTo(context.Background(), "sports", zsse.Event{
		ID:   history.ID,
		Data: []byte("sports-collision"),
	})
	pub.Broadcast(context.Background(), zsse.Event{
		ID:   history.ID,
		Data: []byte("global-collision"),
	})

	// The same ID on the replay's own topic remains a duplicate. A fresh event
	// published afterwards is the ordering fence that proves the duplicate was
	// handled.
	pub.BroadcastTo(context.Background(), "news", history)
	fresh := replayer.Store(zsse.Event{Data: []byte("fresh")})
	pub.BroadcastTo(context.Background(), "news", fresh)

	waitFor(t, 2*time.Second, func() bool {
		body := rec.BodyString()
		return strings.Contains(body, "data: sports-collision") &&
			strings.Contains(body, "data: global-collision") &&
			strings.Contains(body, "data: fresh")
	}, "events after the scoped replay")

	body := rec.BodyString()
	for _, want := range []string{"sports-collision", "global-collision", "fresh"} {
		if got := strings.Count(body, "data: "+want); got != 1 {
			t.Fatalf("%s delivered %d times, want 1\n%s", want, got, body)
		}
	}
	if got := strings.Count(body, "data: history"); got != 1 {
		t.Fatalf("history delivered %d times after a same-topic rebroadcast, want 1\n%s", got, body)
	}
}

func TestWithReplay_TopicScopedReplayKeepsOtherTopicLiveEvent(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newTestRedisClient(t, mr.Addr())
	news := NewReplayer(client, ReplayerConfig{StreamKey: "multi-topic", Topic: "news"})
	sports := NewReplayer(client, ReplayerConfig{StreamKey: "multi-topic", Topic: "sports"})

	seen := news.Store(zsse.Event{Data: []byte("seen")})
	// The sports event has an older stream ID than the news event the replay
	// is about to send, but the replay does not cover sports.
	sportsEvent := sports.Store(zsse.Event{Data: []byte("sports-live")})
	history := news.Store(zsse.Event{Data: []byte("history")})
	sportsID, sportsOK := parseStreamID(sportsEvent.ID)
	historyID, historyOK := parseStreamID(history.ID)
	if !sportsOK || !historyOK || !historyID.after(sportsID) {
		t.Fatalf("sports ID %q must precede history ID %q", sportsEvent.ID, history.ID)
	}

	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "sub"})
	pub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "pub"})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, seen.ID)
	rec := newSyncRecorder()

	hook := replayHook{inner: news, during: func() {
		pub.BroadcastTo(context.Background(), "sports", sportsEvent)
		waitFor(t, 2*time.Second, func() bool {
			sub.mu.Lock()
			defer sub.mu.Unlock()
			var buffered int
			for _, buf := range sub.held {
				buffered += len(buf.events)
			}
			return buffered >= 1
		}, "sports event buffered during replay")
	}}

	stream, err := sub.WithReplay(rec, req, hook, "news", "sports")
	if err != nil {
		t.Fatalf("WithReplay: %v", err)
	}
	defer func() {
		sub.Unregister(context.Background(), stream)
		_ = stream.Close()
	}()

	body := rec.BodyString()
	if got := strings.Count(body, "data: history"); got != 1 {
		t.Fatalf("history delivered %d times, want 1\n%s", got, body)
	}
	if got := strings.Count(body, "data: sports-live"); got != 1 {
		t.Fatalf("cross-topic live event delivered %d times, want 1\n%s", got, body)
	}
	if strings.Index(body, "data: history") > strings.Index(body, "data: sports-live") {
		t.Fatalf("cross-topic event arrived before replayed history\n%s", body)
	}
}

func TestWithReplay_RejectsUnscopedReplayerForTopics(t *testing.T) {
	mr := miniredis.RunT(t)
	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "sub"})
	replayer := NewReplayer(newTestRedisClient(t, mr.Addr()), ReplayerConfig{
		StreamKey: "unscoped",
	})
	replayer.Store(zsse.Event{Data: []byte("tenant-a")})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, "0-0")
	rec := httptest.NewRecorder()

	_, err := sub.WithReplay(rec, req, replayer, "tenant-b")
	if err == nil || !strings.Contains(err.Error(), "replays every topic") {
		t.Fatalf("WithReplay error = %v, want unscoped replayer rejection", err)
	}
	if rec.Body.Len() != 0 || rec.Header().Get(httpx.HeaderContentType) != "" {
		t.Fatalf("rejection wrote a response: body %q, Content-Type %q",
			rec.Body.String(), rec.Header().Get(httpx.HeaderContentType))
	}
}

func TestWithReplay_ScopedReplayDeliversApplicationNumericIDs(t *testing.T) {
	mr := miniredis.RunT(t)
	replayer := NewReplayer(newTestRedisClient(t, mr.Addr()), ReplayerConfig{
		StreamKey: "numeric-ids",
		Topic:     "news",
	})
	history := replayer.Store(zsse.Event{Data: []byte("history")})

	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "sub"})
	pub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "pub"})

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, history.ID)
	rec := newSyncRecorder()
	stream, err := sub.WithReplay(rec, req, replayer, "news")
	if err != nil {
		t.Fatalf("WithReplay: %v", err)
	}
	defer func() {
		sub.Unregister(context.Background(), stream)
		_ = stream.Close()
	}()

	// Application events are not Redis stream entries. Their IDs must not be
	// suppressed by the replay's stream high-water mark, even when they look
	// like small integers or ordered IDs older than the replay start.
	pub.BroadcastTo(context.Background(), "news", zsse.Event{ID: "42", Data: []byte("live-numeric")})
	pub.BroadcastTo(context.Background(), "news", zsse.Event{ID: "42-0", Data: []byte("live-ordered-old")})
	// A rebroadcast of an ID that was actually replayed is still suppressed.
	pub.BroadcastTo(context.Background(), "news", zsse.Event{ID: history.ID, Data: []byte("live-replayed")})

	waitFor(t, 3*time.Second, func() bool {
		body := rec.BodyString()
		return strings.Contains(body, "live-numeric") && strings.Contains(body, "live-ordered-old")
	}, "application-assigned live IDs")

	body := rec.BodyString()
	for _, want := range []string{"live-numeric", "live-ordered-old"} {
		if got := strings.Count(body, "data: "+want); got != 1 {
			t.Fatalf("%s delivered %d times, want 1\n%s", want, got, body)
		}
	}
	if strings.Contains(body, "live-replayed") {
		t.Fatalf("replayed ID was delivered again\n%s", body)
	}
}

func TestUnsubscribeReleasesReplayWrapper(t *testing.T) {
	mr := miniredis.RunT(t)
	replayer := NewReplayer(newTestRedisClient(t, mr.Addr()), ReplayerConfig{
		StreamKey: "wrapper-release",
		Topic:     "news",
	})
	history := replayer.Store(zsse.Event{Data: []byte("history")})

	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{InstanceID: "sub"})
	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set(httpx.HeaderLastEventId, history.ID)
	rec := newSyncRecorder()
	stream, err := sub.WithReplay(rec, req, replayer, "news", "sports")
	if err != nil {
		t.Fatalf("WithReplay: %v", err)
	}
	defer func() {
		sub.Unregister(context.Background(), stream)
		_ = stream.Close()
	}()

	sub.mu.Lock()
	sportsWrapper, sportsOK := sub.regWrappers[stream]["sports"]
	newsWrapper, newsOK := sub.regWrappers[stream]["news"]
	sub.mu.Unlock()
	if !sportsOK || !newsOK {
		t.Fatalf("topic wrappers missing after replay: sports=%v news=%v", sportsOK, newsOK)
	}

	sub.Unsubscribe(context.Background(), stream, "sports")

	sub.mu.Lock()
	_, sportsStillThere := sub.regWrappers[stream]["sports"]
	_, originStillThere := sub.wrapperOrigins[sportsWrapper]
	_, newsStillThere := sub.regWrappers[stream]["news"]
	_, newsOriginStillThere := sub.wrapperOrigins[newsWrapper]
	sub.mu.Unlock()
	if sportsStillThere {
		t.Fatal("sports wrapper was retained after Unsubscribe")
	}
	if originStillThere {
		t.Fatal("sports wrapper origin was retained after Unsubscribe")
	}
	if !newsStillThere || !newsOriginStillThere {
		t.Fatal("news wrapper was removed by another topic's Unsubscribe")
	}

	// The shared filter state survives, so a re-subscribe recreates a wrapper
	// that still deduplicates the replayed stream.
	sub.Subscribe(context.Background(), stream, "sports")
	sub.mu.Lock()
	_, recreated := sub.regWrappers[stream]["sports"]
	sub.mu.Unlock()
	if !recreated {
		t.Fatal("re-subscribe did not recreate the sports wrapper")
	}
}
