//go:build integration

package sse

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.zerohttp.dev/zerohttp/v2/httpx"
	zsse "go.zerohttp.dev/zerohttp/v2/sse"
)

// soakDuration returns how long the churn soak runs. CI uses the default; set
// SSE_REDIS_SOAK_DURATION to run it longer locally.
func soakDuration(t *testing.T) time.Duration {
	t.Helper()
	const defaultDuration = 3 * time.Second
	value := os.Getenv("SSE_REDIS_SOAK_DURATION")
	if value == "" {
		return defaultDuration
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration <= 0 {
		t.Fatalf("SSE_REDIS_SOAK_DURATION = %q, want a positive duration", value)
	}
	return duration
}

func soakMaxLen(t *testing.T) int64 {
	t.Helper()
	const defaultMaxLen = 1000
	value := os.Getenv("SSE_REDIS_SOAK_MAXLEN")
	if value == "" {
		return defaultMaxLen
	}
	maxLen, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		t.Fatalf("SSE_REDIS_SOAK_MAXLEN = %q, want an integer", value)
	}
	return maxLen
}

// TestIntegration_SoakChurn continuously registers, subscribes, broadcasts,
// replays, unsubscribes, and unregisters connections against real Redis. It is
// a race-detector and lifecycle-leak check rather than a benchmark.
func TestIntegration_SoakChurn(t *testing.T) {
	client := newIntegrationClient(t)
	prefix := integrationKey("soak") + ":"
	b := newIntegrationBroadcaster(t, client, "soak", prefix)
	maxLen := soakMaxLen(t)
	replayer := NewReplayer(client, ReplayerConfig{
		StreamKey: integrationKey("soak-events"),
		Topic:     "soak",
		MaxLen:    maxLen,
	})
	t.Cleanup(func() { _ = client.Del(context.Background(), replayer.key).Err() })

	duration := soakDuration(t)
	t.Logf("soak duration: %v, maxlen: %d", duration, maxLen)
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	topics := []string{"soak-a", "soak-b", "soak-c"}
	const workers = 6

	baselineGoroutines := runtime.NumGoroutine()
	var baselineMem runtime.MemStats
	runtime.ReadMemStats(&baselineMem)

	var peakGoroutines atomic.Int64
	var peakHeap atomic.Uint64
	samplerDone := make(chan struct{})
	go func() {
		defer close(samplerDone)
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				goroutines := int64(runtime.NumGoroutine())
				for {
					current := peakGoroutines.Load()
					if goroutines <= current || peakGoroutines.CompareAndSwap(current, goroutines) {
						break
					}
				}
				var mem runtime.MemStats
				runtime.ReadMemStats(&mem)
				for {
					current := peakHeap.Load()
					if mem.HeapAlloc <= current || peakHeap.CompareAndSwap(current, mem.HeapAlloc) {
						break
					}
				}
			}
		}
	}()

	var wg sync.WaitGroup
	var operations atomic.Int64
	errs := make(chan error, workers)
	for worker := range workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 1; ctx.Err() == nil; i++ {
				operations.Add(1)
				topic := topics[(worker+i)%len(topics)]
				rec := newSyncRecorder()
				req := httptest.NewRequest(http.MethodGet, "/events", nil)
				conn, err := zsse.New(rec, req)
				if err != nil {
					errs <- err
					return
				}

				b.Register(ctx, conn)
				b.Subscribe(ctx, conn, topic)
				event := zsse.Event{
					Name: topic,
					Data: []byte(fmt.Sprintf("worker=%d seq=%d", worker, i)),
				}
				b.BroadcastTo(ctx, topic, event)
				b.Broadcast(ctx, event)

				if i%10 == 0 {
					stored := replayer.Store(event)
					replayReq := httptest.NewRequest(http.MethodGet, "/events", nil)
					replayReq.Header.Set(httpx.HeaderLastEventId, stored.ID)
					replayRec := newSyncRecorder()
					stream, err := b.WithReplay(replayRec, replayReq, replayer, "soak", topic)
					if err != nil {
						errs <- err
						_ = conn.Close()
						return
					}
					b.Unregister(ctx, stream)
					_ = stream.Close()
				}

				b.Unsubscribe(ctx, conn, topic)
				b.Unregister(ctx, conn)
				_ = conn.Close()
			}
		}(worker)
	}
	wg.Wait()
	<-samplerDone
	close(errs)
	for err := range errs {
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("soak worker: %v", err)
		}
	}

	waitFor(t, 5*time.Second, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return len(b.conns) == 0 && len(b.held) == 0 &&
			len(b.topicSubs) == 0 && len(b.subRetries) == 0
	}, "soak cleanup to leave no local state")

	for _, topic := range topics {
		waitFor(t, 5*time.Second, func() bool {
			counts, err := client.PubSubNumSub(context.Background(), b.channel(topic)).Result()
			if err != nil {
				return false
			}
			return counts[b.channel(topic)] == 0
		}, "soak cleanup to release Redis subscription "+topic)
	}

	stats := b.Stats()
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	<-b.done
	time.Sleep(50 * time.Millisecond)
	runtime.GC()
	var finalMem runtime.MemStats
	runtime.ReadMemStats(&finalMem)

	usedMemory := "unknown"
	if info, err := client.Info(context.Background(), "memory").Result(); err == nil {
		for _, line := range strings.Split(info, "\r\n") {
			if value, ok := strings.CutPrefix(line, "used_memory_human:"); ok {
				usedMemory = value
				break
			}
		}
	}

	const mib = 1 << 20
	t.Logf("soak result: duration=%v operations=%d published=%d publish_errors=%d dropped=%d replay_overflows=%d channel_closes=%d",
		duration, operations.Load(), stats.Published, stats.PublishErrors,
		stats.Dropped, stats.ReplayOverflows, stats.ChannelCloses)
	t.Logf("soak resources: goroutines baseline=%d peak=%d final=%d, heap MiB baseline=%d peak=%d final=%d, redis used_memory=%s",
		baselineGoroutines, peakGoroutines.Load(), runtime.NumGoroutine(),
		baselineMem.HeapAlloc/mib, peakHeap.Load()/mib, finalMem.HeapAlloc/mib, usedMemory)
}
