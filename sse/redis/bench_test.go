package sse

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	zsse "go.zerohttp.dev/zerohttp/v2/sse"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newBenchBroadcaster(b *testing.B, addr string) *Broadcaster {
	b.Helper()
	client := redis.NewClient(&redis.Options{Addr: addr})
	b.Cleanup(func() { _ = client.Close() })
	br := New(client, Config{InstanceID: "bench"})
	b.Cleanup(func() { _ = br.Close() })
	return br
}

func benchmarkConnections(b *testing.B, br *Broadcaster, n int) {
	b.Helper()
	for range n {
		rec := newSyncRecorder()
		req := httptest.NewRequest(http.MethodGet, "/events", nil)
		conn, err := zsse.New(rec, req)
		if err != nil {
			b.Fatalf("sse.New: %v", err)
		}
		b.Cleanup(func() { _ = conn.Close() })
		br.Register(context.Background(), conn)
		br.Subscribe(context.Background(), conn, "bench")
	}
}

func BenchmarkBroadcaster_BroadcastTo_NoLocalSubscribers(b *testing.B) {
	mr := miniredis.RunT(b)
	br := newBenchBroadcaster(b, mr.Addr())
	event := zsse.Event{Name: "bench", Data: []byte("hello")}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		br.BroadcastTo(ctx, "bench", event)
	}
}

func BenchmarkBroadcaster_BroadcastTo_100LocalSubscribers(b *testing.B) {
	mr := miniredis.RunT(b)
	br := newBenchBroadcaster(b, mr.Addr())
	benchmarkConnections(b, br, 100)
	event := zsse.Event{Name: "bench", Data: []byte("hello")}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		br.BroadcastTo(ctx, "bench", event)
	}
}

func BenchmarkBroadcaster_Broadcast_NoLocalConnections(b *testing.B) {
	mr := miniredis.RunT(b)
	br := newBenchBroadcaster(b, mr.Addr())
	event := zsse.Event{Name: "bench", Data: []byte("hello")}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		br.Broadcast(ctx, event)
	}
}

func newBenchReplayer(b *testing.B, addr string, cfg ReplayerConfig) *Replayer {
	b.Helper()
	client := redis.NewClient(&redis.Options{Addr: addr})
	b.Cleanup(func() { _ = client.Close() })
	return NewReplayer(client, cfg)
}

func BenchmarkReplayer_Store(b *testing.B) {
	mr := miniredis.RunT(b)
	r := newBenchReplayer(b, mr.Addr(), ReplayerConfig{MaxLen: 1000})
	event := zsse.Event{Name: "bench", Data: []byte("hello")}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		r.Store(event)
	}
}

func BenchmarkReplayer_Replay100(b *testing.B) {
	mr := miniredis.RunT(b)
	r := newBenchReplayer(b, mr.Addr(), ReplayerConfig{MaxLen: 1000})
	for i := range 100 {
		r.Store(zsse.Event{Name: "bench", Data: []byte(fmt.Sprintf("event-%d", i))})
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		count, err := r.Replay("", func(zsse.Event) error { return nil })
		if err != nil {
			b.Fatalf("Replay: %v", err)
		}
		if count != 100 {
			b.Fatalf("replayed %d events, want 100", count)
		}
	}
}
