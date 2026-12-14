package sse

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	zsse "go.zerohttp.dev/zerohttp/v2/sse"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestReplayer(t *testing.T, addr string, cfg ...ReplayerConfig) (*Replayer, *redis.Client) {
	t.Helper()
	client := newTestRedisClient(t, addr)
	r := NewReplayer(client, cfg...)
	return r, client
}

func TestReplayer_StoreAndReplay(t *testing.T) {
	mr := miniredis.RunT(t)
	r, _ := newTestReplayer(t, mr.Addr())

	first := r.Store(zsse.Event{Name: "one", Data: []byte("1"), Retry: time.Second})
	second := r.Store(zsse.Event{Name: "two", Data: []byte("2")})
	third := r.Store(zsse.Event{Name: "three", Data: []byte("3")})

	if first.ID == "" || second.ID == "" || third.ID == "" {
		t.Fatalf("Store did not assign IDs: %q %q %q", first.ID, second.ID, third.ID)
	}
	if first.Name != "one" || string(first.Data) != "1" || first.Retry != time.Second {
		t.Fatalf("Store changed the event: %+v", first)
	}

	var replayed []zsse.Event
	count, err := r.Replay("", func(event zsse.Event) error {
		replayed = append(replayed, event)
		return nil
	})
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if count != 3 {
		t.Fatalf("replayed %d events, want 3", count)
	}
	if replayed[0].ID != first.ID || replayed[1].ID != second.ID || replayed[2].ID != third.ID {
		t.Fatalf("replayed IDs = %q %q %q", replayed[0].ID, replayed[1].ID, replayed[2].ID)
	}

	replayed = nil
	count, err = r.Replay(first.ID, func(event zsse.Event) error {
		replayed = append(replayed, event)
		return nil
	})
	if err != nil {
		t.Fatalf("Replay after ID: %v", err)
	}
	if count != 2 || len(replayed) != 2 {
		t.Fatalf("replayed %d events after %q, want 2", count, first.ID)
	}

	stats := r.Stats()
	if stats.Stored != 3 {
		t.Fatalf("Stored = %d, want 3", stats.Stored)
	}
	if stats.Replayed != 5 {
		t.Fatalf("Replayed = %d, want 5", stats.Replayed)
	}
}

func TestReplayer_ReplayAdvancesWithPageSizeOne(t *testing.T) {
	mr := miniredis.RunT(t)
	// A MaxEventBytes above replayPageBytes makes pageSize return 1.
	r, _ := newTestReplayer(t, mr.Addr(), ReplayerConfig{MaxEventBytes: 8 << 20})

	first := r.Store(zsse.Event{Name: "one", Data: []byte("1")})
	r.Store(zsse.Event{Name: "two", Data: []byte("2")})
	r.Store(zsse.Event{Name: "three", Data: []byte("3")})
	if got := r.pageSize(); got != 1 {
		t.Fatalf("pageSize() = %d, want 1 for this test", got)
	}

	type result struct {
		count int
		err   error
	}
	done := make(chan result, 1)
	go func() {
		count, err := r.Replay(first.ID, func(zsse.Event) error { return nil })
		done <- result{count: count, err: err}
	}()

	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("Replay: %v", got.err)
		}
		if got.count != 2 {
			t.Fatalf("Replay returned %d events, want 2", got.count)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Replay did not return; pagination did not advance")
	}
}

func TestReplayer_TopicScoping(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newTestRedisClient(t, mr.Addr())
	const key = "shared-events"

	news := NewReplayer(client, ReplayerConfig{StreamKey: key, Topic: "news"})
	sports := NewReplayer(client, ReplayerConfig{StreamKey: key, Topic: "sports"})
	all := NewReplayer(client, ReplayerConfig{StreamKey: key})

	firstNews := news.Store(zsse.Event{Name: "n1", Data: []byte("n1")})
	sports.Store(zsse.Event{Name: "s1", Data: []byte("s1")})
	news.Store(zsse.Event{Name: "n2", Data: []byte("n2")})

	collect := func(r *Replayer, afterID string) []string {
		t.Helper()
		var got []string
		count, err := r.Replay(afterID, func(event zsse.Event) error {
			got = append(got, string(event.Data))
			return nil
		})
		if err != nil {
			t.Fatalf("Replay: %v", err)
		}
		if count != len(got) {
			t.Fatalf("count = %d, collected %d events", count, len(got))
		}
		return got
	}

	newsEvents := collect(news, "")
	if strings.Join(newsEvents, ",") != "n1,n2" {
		t.Fatalf("news replay = %v, want [n1 n2]", newsEvents)
	}
	newsAfter := collect(news, firstNews.ID)
	if strings.Join(newsAfter, ",") != "n2" {
		t.Fatalf("news replay after %q = %v, want [n2]", firstNews.ID, newsAfter)
	}
	sportsEvents := collect(sports, "")
	if strings.Join(sportsEvents, ",") != "s1" {
		t.Fatalf("sports replay = %v, want [s1]", sportsEvents)
	}
	allEvents := collect(all, "")
	if len(allEvents) != 3 {
		t.Fatalf("unscoped replay = %v, want 3 events", allEvents)
	}
}

func TestReplayer_SizeLimit(t *testing.T) {
	mr := miniredis.RunT(t)
	errs := make(chan error, 1)
	r := NewReplayer(newTestRedisClient(t, mr.Addr()), ReplayerConfig{
		MaxEventBytes: 64,
		OnError: func(err error) {
			select {
			case errs <- err:
			default:
			}
		},
	})

	stored := r.Store(zsse.Event{Data: []byte(strings.Repeat("x", 256))})
	if stored.ID != "" {
		t.Fatalf("Store assigned ID %q to an oversized event", stored.ID)
	}

	select {
	case err := <-errs:
		if !strings.Contains(err.Error(), "MaxEventBytes") {
			t.Fatalf("error = %v, want size limit error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for size limit error")
	}
	stats := r.Stats()
	if stats.Stored != 0 {
		t.Fatalf("Stored = %d, want 0", stats.Stored)
	}
	if stats.Dropped != 1 {
		t.Fatalf("Dropped = %d, want 1", stats.Dropped)
	}
}

func TestReplayer_SizeLimitDisabled(t *testing.T) {
	mr := miniredis.RunT(t)
	r := NewReplayer(newTestRedisClient(t, mr.Addr()), ReplayerConfig{MaxEventBytes: -1})

	stored := r.Store(zsse.Event{Data: []byte(strings.Repeat("x", 4096))})
	if stored.ID == "" {
		t.Fatal("Store did not assign an ID with the size limit disabled")
	}
	if got := r.Stats().Dropped; got != 0 {
		t.Fatalf("Dropped = %d, want 0", got)
	}
}

type blockingStreamClient struct {
	StreamClient
}

func (blockingStreamClient) XAdd(ctx context.Context, _ *redis.XAddArgs) *redis.StringCmd {
	<-ctx.Done()
	return redis.NewStringResult("", ctx.Err())
}

func (blockingStreamClient) XRange(ctx context.Context, _, _, _ string) *redis.XMessageSliceCmd {
	<-ctx.Done()
	return redis.NewXMessageSliceCmdResult(nil, ctx.Err())
}

func (blockingStreamClient) XRangeN(ctx context.Context, _, _, _ string, _ int64) *redis.XMessageSliceCmd {
	<-ctx.Done()
	return redis.NewXMessageSliceCmdResult(nil, ctx.Err())
}

func (blockingStreamClient) XRevRangeN(ctx context.Context, _, _, _ string, _ int64) *redis.XMessageSliceCmd {
	<-ctx.Done()
	return redis.NewXMessageSliceCmdResult(nil, ctx.Err())
}

type countingStreamClient struct {
	StreamClient
	rangeCalls atomic.Int64
}

func (c *countingStreamClient) XRangeN(ctx context.Context, stream, start, stop string, count int64) *redis.XMessageSliceCmd {
	c.rangeCalls.Add(1)
	return c.StreamClient.XRangeN(ctx, stream, start, stop, count)
}

func TestReplayer_ReplayPaginates(t *testing.T) {
	mr := miniredis.RunT(t)
	counting := &countingStreamClient{StreamClient: newTestRedisClient(t, mr.Addr())}
	r := NewReplayer(counting)

	const total = replayPageSize + 50
	ids := make([]string, total)
	for i := range total {
		ids[i] = r.Store(zsse.Event{Data: []byte("x")}).ID
	}

	var got []string
	count, err := r.Replay("", func(event zsse.Event) error {
		got = append(got, event.ID)
		return nil
	})
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if count != total || len(got) != total {
		t.Fatalf("Replay sent %d events (count %d), want %d", len(got), count, total)
	}
	for i := range total {
		if got[i] != ids[i] {
			t.Fatalf("event %d ID = %q, want %q", i, got[i], ids[i])
		}
	}
	if calls := counting.rangeCalls.Load(); calls < 2 {
		t.Fatalf("XRANGE calls = %d, want at least 2 pages", calls)
	}

	// The afterID boundary must not be sent again when it falls on a page edge.
	counting.rangeCalls.Store(0)
	got = got[:0]
	count, err = r.Replay(ids[replayPageSize-1], func(event zsse.Event) error {
		got = append(got, event.ID)
		return nil
	})
	if err != nil {
		t.Fatalf("Replay after page edge: %v", err)
	}
	if count != total-replayPageSize || len(got) != total-replayPageSize {
		t.Fatalf("Replay after page edge sent %d events (count %d), want %d",
			len(got), count, total-replayPageSize)
	}
	if got[0] != ids[replayPageSize] {
		t.Fatalf("first event after boundary = %q, want %q", got[0], ids[replayPageSize])
	}
}

func TestReplayer_OperationTimeout(t *testing.T) {
	mr := miniredis.RunT(t)
	errs := make(chan error, 1)
	r := NewReplayer(blockingStreamClient{StreamClient: newTestRedisClient(t, mr.Addr())}, ReplayerConfig{
		OperationTimeout: 25 * time.Millisecond,
		OnError: func(err error) {
			select {
			case errs <- err:
			default:
			}
		},
	})

	start := time.Now()
	r.Store(zsse.Event{Data: []byte("x")})
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Store took %v, operation timeout was not enforced", elapsed)
	}
	select {
	case err := <-errs:
		if !strings.Contains(err.Error(), "context deadline exceeded") {
			t.Fatalf("Store error = %v, want deadline exceeded", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for store timeout")
	}

	start = time.Now()
	if _, err := r.Replay("", func(zsse.Event) error { return nil }); err == nil {
		t.Fatal("Replay did not return a timeout error")
	} else if !strings.Contains(err.Error(), "context deadline exceeded") {
		t.Fatalf("Replay error = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Replay took %v, operation timeout was not enforced", elapsed)
	}

	stats := r.Stats()
	if stats.StoreErrors != 1 {
		t.Fatalf("StoreErrors = %d, want 1", stats.StoreErrors)
	}
	if stats.ReplayErrors != 1 {
		t.Fatalf("ReplayErrors = %d, want 1", stats.ReplayErrors)
	}
}

func TestReplayer_MaxLen(t *testing.T) {
	mr := miniredis.RunT(t)
	r, _ := newTestReplayer(t, mr.Addr(), ReplayerConfig{MaxLen: 2})

	r.Store(zsse.Event{Data: []byte("1")})
	r.Store(zsse.Event{Data: []byte("2")})
	r.Store(zsse.Event{Data: []byte("3")})

	count, err := r.Replay("", func(zsse.Event) error { return nil })
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if count != 2 {
		t.Fatalf("replayed %d events, want 2 after max length trimming", count)
	}
}

func TestReplayer_ReplayStopsOnSendError(t *testing.T) {
	mr := miniredis.RunT(t)
	r, _ := newTestReplayer(t, mr.Addr())

	r.Store(zsse.Event{Data: []byte("1")})
	r.Store(zsse.Event{Data: []byte("2")})

	want := errors.New("send failed")
	sends := 0
	count, err := r.Replay("", func(zsse.Event) error {
		sends++
		if sends == 2 {
			return want
		}
		return nil
	})
	if !errors.Is(err, want) {
		t.Fatalf("Replay error = %v, want %v", err, want)
	}
	if count != 1 {
		t.Fatalf("count = %d, want 1 successful send", count)
	}
	if got := r.Stats().Replayed; got != 1 {
		t.Fatalf("Replayed = %d, want 1 after partial replay", got)
	}
}

func TestReplayer_ReplayDropsOversizedEntry(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newTestRedisClient(t, mr.Addr())

	writer := NewReplayer(client, ReplayerConfig{MaxEventBytes: -1})
	stored := writer.Store(zsse.Event{Data: []byte(strings.Repeat("x", 1024))})
	if stored.ID == "" {
		t.Fatal("Store did not persist the oversized entry")
	}

	errs := make(chan error, 1)
	reader := NewReplayer(client, ReplayerConfig{
		MaxEventBytes: 64,
		OnError: func(err error) {
			select {
			case errs <- err:
			default:
			}
		},
	})
	count, err := reader.Replay("", func(zsse.Event) error { return nil })
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if count != 0 {
		t.Fatalf("replayed %d events, want 0", count)
	}
	select {
	case err := <-errs:
		if !strings.Contains(err.Error(), "MaxEventBytes") {
			t.Fatalf("error = %v, want size limit error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for replay size error")
	}
	if got := reader.Stats().Dropped; got != 1 {
		t.Fatalf("Dropped = %d, want 1", got)
	}
}

func TestReplayer_MaxLenNegativeDisablesTrim(t *testing.T) {
	mr := miniredis.RunT(t)
	r, client := newTestReplayer(t, mr.Addr(), ReplayerConfig{MaxLen: -1})
	if r.maxLen != -1 {
		t.Fatalf("maxLen = %d, want -1", r.maxLen)
	}

	for range 3 {
		r.Store(zsse.Event{Data: []byte("x")})
	}
	if got := client.XLen(context.Background(), r.key).Val(); got != 3 {
		t.Fatalf("stream length = %d, want 3", got)
	}
	if got := r.Stats().Stored; got != 3 {
		t.Fatalf("Stored = %d, want 3", got)
	}
}

func TestReplayer_OnErrorPanicIsRecovered(t *testing.T) {
	mr := miniredis.RunT(t)
	r, _ := newTestReplayer(t, mr.Addr(), ReplayerConfig{
		MaxEventBytes: 1,
		OnError:       func(error) { panic("boom") },
	})

	event := r.Store(zsse.Event{Data: []byte("too large")})
	if event.ID != "" {
		t.Fatalf("oversized store returned ID %q", event.ID)
	}
	if got := r.Stats().Dropped; got != 1 {
		t.Fatalf("Dropped = %d, want 1", got)
	}
}

func TestReplayer_ReplayInvalidID(t *testing.T) {
	mr := miniredis.RunT(t)
	r, _ := newTestReplayer(t, mr.Addr())
	r.Store(zsse.Event{Data: []byte("one")})
	r.Store(zsse.Event{Data: []byte("two")})

	var replayed []zsse.Event
	count, err := r.Replay("not-an-id", func(event zsse.Event) error {
		replayed = append(replayed, event)
		return nil
	})
	if err == nil {
		t.Fatal("Replay accepted an invalid Last-Event-ID")
	}
	if !strings.Contains(err.Error(), "invalid Last-Event-ID") {
		t.Fatalf("Replay error = %v, want invalid Last-Event-ID", err)
	}
	if count != 0 || len(replayed) != 0 {
		t.Fatalf("Replay sent %d events (count %d), want none", len(replayed), count)
	}
}

func TestReplayer_ReplaySkipsBareMillisecondID(t *testing.T) {
	mr := miniredis.RunT(t)
	r, _ := newTestReplayer(t, mr.Addr(), ReplayerConfig{MaxLen: -1})
	first := r.Store(zsse.Event{Data: []byte("one")})
	r.Store(zsse.Event{Data: []byte("two")})

	bare, _, _ := strings.Cut(first.ID, "-")
	var ids []string
	count, err := r.Replay(bare, func(event zsse.Event) error {
		ids = append(ids, event.ID)
		return nil
	})
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if count != 1 || len(ids) != 1 {
		t.Fatalf("Replay sent %d events %v, want only the second entry", count, ids)
	}
	if ids[0] == first.ID {
		t.Fatalf("Replay sent the already-seen entry %q", first.ID)
	}
}

func TestReplayer_ValidateReplayID(t *testing.T) {
	mr := miniredis.RunT(t)
	r, _ := newTestReplayer(t, mr.Addr())

	valid := []string{"", "0-0", "1-0", "1234567890123-7", "42"}
	for _, id := range valid {
		if err := r.ValidateReplayID(id); err != nil {
			t.Errorf("ValidateReplayID(%q) = %v, want nil", id, err)
		}
	}
	invalid := []string{"not-an-id", "1-", "-1", "1-2-3", " 1-0"}
	for _, id := range invalid {
		if err := r.ValidateReplayID(id); err == nil {
			t.Errorf("ValidateReplayID(%q) = nil, want an error", id)
		}
	}
}

func TestReplayer_PageSize(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newTestRedisClient(t, mr.Addr())

	tests := []struct {
		name          string
		maxEventBytes int
		want          int64
	}{
		{name: "default", maxEventBytes: 0, want: 4},
		{name: "small events", maxEventBytes: 128 << 10, want: replayPageSize},
		{name: "large events", maxEventBytes: 8 << 20, want: 1},
		{name: "unlimited", maxEventBytes: -1, want: replayPageSize},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := NewReplayer(client, ReplayerConfig{MaxEventBytes: tt.maxEventBytes})
			if got := r.pageSize(); got != tt.want {
				t.Fatalf("pageSize() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestReplayGap(t *testing.T) {
	tests := []struct {
		name       string
		after      streamID
		maxDeleted string
		want       bool
	}{
		{name: "no deletions", after: streamID{ms: 10}, maxDeleted: "0-0", want: false},
		{name: "deleted before after", after: streamID{ms: 10}, maxDeleted: "9-0", want: false},
		{name: "deleted at after", after: streamID{ms: 10}, maxDeleted: "10-0", want: false},
		{name: "deleted after after", after: streamID{ms: 10}, maxDeleted: "11-0", want: true},
		{name: "missing field", after: streamID{ms: 10}, maxDeleted: "", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := replayGap(tt.after, tt.maxDeleted); got != tt.want {
				t.Fatalf("replayGap(%v, %q) = %v, want %v", tt.after, tt.maxDeleted, got, tt.want)
			}
		})
	}
}

func TestTrimmedGap(t *testing.T) {
	tests := []struct {
		name         string
		after        streamID
		firstID      string
		entriesAdded int64
		length       int64
		want         bool
	}{
		{name: "no removals", after: streamID{ms: 10}, firstID: "10-0", entriesAdded: 5, length: 5, want: false},
		{name: "removed before after", after: streamID{ms: 10}, firstID: "5-0", entriesAdded: 10, length: 5, want: false},
		{name: "removed at after", after: streamID{ms: 10}, firstID: "10-0", entriesAdded: 10, length: 5, want: false},
		{name: "removed after after", after: streamID{ms: 5}, firstID: "10-0", entriesAdded: 10, length: 5, want: true},
		{name: "empty after removals", after: streamID{ms: 5}, firstID: "", entriesAdded: 10, length: 0, want: true},
		{name: "metadata missing", after: streamID{ms: 5}, firstID: "", entriesAdded: 0, length: 3, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := trimmedGap(tt.after, tt.firstID, tt.entriesAdded, tt.length)
			if got != tt.want {
				t.Fatalf("trimmedGap(%v, %q, %d, %d) = %v, want %v",
					tt.after, tt.firstID, tt.entriesAdded, tt.length, got, tt.want)
			}
		})
	}
}

type failXAddClient struct {
	StreamClient
}

func (failXAddClient) XAdd(context.Context, *redis.XAddArgs) *redis.StringCmd {
	return redis.NewStringResult("", errors.New("xadd failed"))
}

func TestReplayer_StoreReportsError(t *testing.T) {
	mr := miniredis.RunT(t)
	errs := make(chan error, 1)
	r := NewReplayer(failXAddClient{StreamClient: newTestRedisClient(t, mr.Addr())}, ReplayerConfig{
		OnError: func(err error) {
			select {
			case errs <- err:
			default:
			}
		},
	})

	event := r.Store(zsse.Event{Data: []byte("1")})
	if event.ID != "" {
		t.Fatalf("Store assigned ID %q on failure", event.ID)
	}

	select {
	case err := <-errs:
		if !strings.Contains(err.Error(), "xadd failed") {
			t.Fatalf("error = %v, want xadd failure", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for store error")
	}
	if got := r.Stats().StoreErrors; got != 1 {
		t.Fatalf("StoreErrors = %d, want 1", got)
	}
}

func TestReplayer_ReplaySkipsMalformedEntries(t *testing.T) {
	mr := miniredis.RunT(t)
	var decodeErrs atomic.Int32
	r, client := newTestReplayer(t, mr.Addr(), ReplayerConfig{
		OnError: func(error) { decodeErrs.Add(1) },
	})

	ctx := context.Background()
	if err := client.XAdd(ctx, &redis.XAddArgs{
		Stream: DefaultReplayerConfig.StreamKey,
		Values: map[string]any{"event": "not-json"},
	}).Err(); err != nil {
		t.Fatalf("XAdd malformed: %v", err)
	}
	if err := client.XAdd(ctx, &redis.XAddArgs{
		Stream: DefaultReplayerConfig.StreamKey,
		Values: map[string]any{"other": "missing event field"},
	}).Err(); err != nil {
		t.Fatalf("XAdd missing field: %v", err)
	}
	stored := r.Store(zsse.Event{Data: []byte("valid")})

	count, err := r.Replay("", func(zsse.Event) error { return nil })
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if count != 1 {
		t.Fatalf("replayed %d events, want 1 valid event", count)
	}
	if got := decodeErrs.Load(); got != 2 {
		t.Fatalf("reported %d malformed entries, want 2", got)
	}
	if got := r.Stats().DecodeErrors; got != 2 {
		t.Fatalf("DecodeErrors = %d, want 2", got)
	}
	if stored.ID == "" {
		t.Fatal("valid event has no ID")
	}
}

// appendDuringRangeClient appends one event after Replay captured the stream
// tail but before the first page is fetched.
type appendDuringRangeClient struct {
	StreamClient
	once      sync.Once
	appended  string
	appendErr error
}

func (c *appendDuringRangeClient) XRangeN(ctx context.Context, stream, start, stop string, count int64) *redis.XMessageSliceCmd {
	c.once.Do(func() {
		payload, err := json.Marshal(zsse.Event{Data: []byte("during")})
		if err != nil {
			c.appendErr = err
			return
		}
		c.appended, c.appendErr = c.StreamClient.XAdd(context.Background(), &redis.XAddArgs{
			Stream: stream,
			Values: map[string]any{eventField: payload, topicField: ""},
		}).Result()
	})
	return c.StreamClient.XRangeN(ctx, stream, start, stop, count)
}

func TestReplayer_ReplayStopsAtSnapshotTail(t *testing.T) {
	mr := miniredis.RunT(t)
	client := &appendDuringRangeClient{StreamClient: newTestRedisClient(t, mr.Addr())}
	r := NewReplayer(client, ReplayerConfig{StreamKey: "snapshot"})

	r.Store(zsse.Event{Data: []byte("first")})
	r.Store(zsse.Event{Data: []byte("second")})

	var got []string
	count, err := r.Replay("", func(event zsse.Event) error {
		got = append(got, string(event.Data))
		return nil
	})
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if client.appendErr != nil {
		t.Fatalf("append during range: %v", client.appendErr)
	}
	if client.appended == "" {
		t.Fatal("test did not append an event during the first page")
	}
	if strings.Join(got, ",") != "first,second" {
		t.Fatalf("replayed %v, want [first second]: the event appended during replay must not be chased", got)
	}
	if count != 2 {
		t.Fatalf("count = %d, want 2", count)
	}

	// The appended event is retained for later replays.
	got = got[:0]
	count, err = r.Replay("", func(event zsse.Event) error {
		got = append(got, string(event.Data))
		return nil
	})
	if err != nil {
		t.Fatalf("Replay after append: %v", err)
	}
	if count != 3 || strings.Join(got, ",") != "first,second,during" {
		t.Fatalf("second replay = %v (count %d), want [first second during]", got, count)
	}
}

func TestReplayer_ReplayEventLimit(t *testing.T) {
	mr := miniredis.RunT(t)
	r, _ := newTestReplayer(t, mr.Addr(), ReplayerConfig{MaxReplayEvents: 2})
	r.Store(zsse.Event{Data: []byte("1")})
	r.Store(zsse.Event{Data: []byte("2")})
	r.Store(zsse.Event{Data: []byte("3")})

	var sent int
	count, err := r.Replay("", func(zsse.Event) error {
		sent++
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "MaxReplayEvents") {
		t.Fatalf("Replay error = %v, want MaxReplayEvents limit", err)
	}
	if count != 2 || sent != 2 {
		t.Fatalf("replayed %d events (%d sent), want 2", count, sent)
	}
}

func TestReplayer_ReplayByteLimit(t *testing.T) {
	mr := miniredis.RunT(t)
	r, _ := newTestReplayer(t, mr.Addr(), ReplayerConfig{
		MaxReplayEvents: -1,
		MaxReplayBytes:  500,
	})
	data := bytes.Repeat([]byte("x"), 200)
	r.Store(zsse.Event{Data: data})
	r.Store(zsse.Event{Data: data})
	r.Store(zsse.Event{Data: data})

	var sent int
	count, err := r.Replay("", func(zsse.Event) error {
		sent++
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "MaxReplayBytes") {
		t.Fatalf("Replay error = %v, want MaxReplayBytes limit", err)
	}
	if count != 1 || sent != 1 {
		t.Fatalf("replayed %d events (%d sent), want 1", count, sent)
	}
}

func TestReplayer_ReplayLimitsDisabled(t *testing.T) {
	mr := miniredis.RunT(t)
	r, _ := newTestReplayer(t, mr.Addr(), ReplayerConfig{
		MaxReplayEvents: -1,
		MaxReplayBytes:  -1,
	})
	r.Store(zsse.Event{Data: []byte("1")})
	r.Store(zsse.Event{Data: []byte("2")})

	count, err := r.Replay("", func(zsse.Event) error { return nil })
	if err != nil {
		t.Fatalf("Replay with disabled limits: %v", err)
	}
	if count != 2 {
		t.Fatalf("replayed %d events, want 2", count)
	}
}

// TestReplayer_ReplayBudgetChargesSkippedEntries verifies that entries the
// replayer skips still consume the replay work budget. Otherwise a stream
// full of other-topic or oversized entries could be iterated without bound
// while nothing is sent to the client.
func TestReplayer_ReplayBudgetChargesSkippedEntries(t *testing.T) {
	t.Run("other topic events count toward MaxReplayEvents", func(t *testing.T) {
		mr := miniredis.RunT(t)
		client := newTestRedisClient(t, mr.Addr())
		writer := NewReplayer(client, ReplayerConfig{
			StreamKey: "scan-topic-events",
			Topic:     "sports",
		})
		for range 5 {
			writer.Store(zsse.Event{Data: []byte("sports")})
		}

		reader := NewReplayer(client, ReplayerConfig{
			StreamKey:       "scan-topic-events",
			Topic:           "news",
			MaxReplayEvents: 2,
			MaxReplayBytes:  -1,
		})
		count, err := reader.Replay("", func(zsse.Event) error {
			t.Fatal("an other-topic entry was sent")
			return nil
		})
		if err == nil || !strings.Contains(err.Error(), "MaxReplayEvents") {
			t.Fatalf("Replay error = %v, want MaxReplayEvents limit", err)
		}
		if count != 0 {
			t.Fatalf("count = %d, want 0", count)
		}
	})

	t.Run("oversized events count toward MaxReplayEvents", func(t *testing.T) {
		mr := miniredis.RunT(t)
		client := newTestRedisClient(t, mr.Addr())
		writer := NewReplayer(client, ReplayerConfig{
			StreamKey:     "scan-size-events",
			MaxEventBytes: -1,
		})
		for range 5 {
			writer.Store(zsse.Event{Data: bytes.Repeat([]byte("x"), 300)})
		}

		reader := NewReplayer(client, ReplayerConfig{
			StreamKey:       "scan-size-events",
			MaxEventBytes:   100,
			MaxReplayEvents: 2,
			MaxReplayBytes:  -1,
		})
		count, err := reader.Replay("", func(zsse.Event) error {
			t.Fatal("an oversized entry was sent")
			return nil
		})
		if err == nil || !strings.Contains(err.Error(), "MaxReplayEvents") {
			t.Fatalf("Replay error = %v, want MaxReplayEvents limit", err)
		}
		if count != 0 {
			t.Fatalf("count = %d, want 0", count)
		}
	})

	t.Run("other topic events count toward MaxReplayBytes", func(t *testing.T) {
		mr := miniredis.RunT(t)
		client := newTestRedisClient(t, mr.Addr())
		writer := NewReplayer(client, ReplayerConfig{
			StreamKey: "scan-topic-bytes",
			Topic:     "sports",
		})
		for range 5 {
			writer.Store(zsse.Event{Data: bytes.Repeat([]byte("x"), 200)})
		}

		reader := NewReplayer(client, ReplayerConfig{
			StreamKey:       "scan-topic-bytes",
			Topic:           "news",
			MaxReplayEvents: -1,
			MaxReplayBytes:  300,
		})
		count, err := reader.Replay("", func(zsse.Event) error {
			t.Fatal("an other-topic entry was sent")
			return nil
		})
		if err == nil || !strings.Contains(err.Error(), "MaxReplayBytes") {
			t.Fatalf("Replay error = %v, want MaxReplayBytes limit", err)
		}
		if count != 0 {
			t.Fatalf("count = %d, want 0", count)
		}
	})
}
