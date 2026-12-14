package sse

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.zerohttp.dev/zerohttp/v2/httpx"
	zsse "go.zerohttp.dev/zerohttp/v2/sse"

	"go.zerohttp.dev/zerohttp/v2/metrics"

	"github.com/alicebob/miniredis/v2"
)

func metricCounterValue(t *testing.T, reg metrics.Registry, name string, want map[string]string) float64 {
	t.Helper()
	for _, family := range reg.Gather() {
		if family.Name != name {
			continue
		}
	metrics:
		for _, metric := range family.Metrics {
			for key, value := range want {
				if metric.Labels[key] != value {
					continue metrics
				}
			}
			return metric.Counter
		}
	}
	t.Fatalf("metric %q with labels %v was not registered", name, want)
	return 0
}

func metricGaugeValue(t *testing.T, reg metrics.Registry, name string, want map[string]string) float64 {
	t.Helper()
	for _, family := range reg.Gather() {
		if family.Name != name {
			continue
		}
	metrics:
		for _, metric := range family.Metrics {
			for key, value := range want {
				if metric.Labels[key] != value {
					continue metrics
				}
			}
			return metric.Gauge
		}
	}
	t.Fatalf("gauge %q with labels %v was not registered", name, want)
	return 0
}

func TestBroadcaster_Metrics(t *testing.T) {
	mr := miniredis.RunT(t)
	client := newTestRedisClient(t, mr.Addr())
	reg := metrics.NewRegistry()
	b := newTestBroadcaster(t, client, Config{
		InstanceID: "metrics",
		Metrics:    reg,
	})
	waitForSubscribers(t, mr, b.channel(""), 1)

	labels := map[string]string{"instance": "metrics"}
	b.Broadcast(context.Background(), zsse.Event{Data: []byte("ok")})
	if got := metricCounterValue(t, reg, metricPublished, labels); got != 1 {
		t.Fatalf("%s = %v, want 1", metricPublished, got)
	}

	// A second instance on the same registry keeps its own labeled series.
	other := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		InstanceID: "other",
		Metrics:    reg,
	})
	waitForSubscribers(t, mr, other.channel(""), 2)
	other.Broadcast(context.Background(), zsse.Event{Data: []byte("other")})
	if got := metricCounterValue(t, reg, metricPublished, map[string]string{"instance": "other"}); got != 1 {
		t.Fatalf("%s for other = %v, want 1", metricPublished, got)
	}
	if got := metricCounterValue(t, reg, metricPublished, labels); got != 1 {
		t.Fatalf("%s for metrics = %v, want 1 after other broadcast", metricPublished, got)
	}

	if err := client.Publish(context.Background(), b.channel(""), "not-json").Err(); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return b.Stats().DecodeErrors == 1
	}, "decode error to be recorded")
	if got := metricCounterValue(t, reg, metricDecodeErrors, labels); got != 1 {
		t.Fatalf("%s = %v, want 1", metricDecodeErrors, got)
	}
}

func TestBroadcaster_Metrics_ConnectionGauge(t *testing.T) {
	mr := miniredis.RunT(t)
	reg := metrics.NewRegistry()
	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		InstanceID: "gauges",
		Metrics:    reg,
	})
	labels := map[string]string{"instance": "gauges"}

	first, _ := newTestConnection(t)
	b.Register(context.Background(), first)
	second, _ := newTestConnection(t)
	b.Register(context.Background(), second)
	if got := metricGaugeValue(t, reg, metricConnections, labels); got != 2 {
		t.Fatalf("%s = %v, want 2", metricConnections, got)
	}

	b.Unregister(context.Background(), first)
	if got := metricGaugeValue(t, reg, metricConnections, labels); got != 1 {
		t.Fatalf("%s = %v, want 1 after unregister", metricConnections, got)
	}
	b.Unregister(context.Background(), second)
	if got := metricGaugeValue(t, reg, metricConnections, labels); got != 0 {
		t.Fatalf("%s = %v, want 0 after all unregisters", metricConnections, got)
	}
}

func TestBroadcaster_Metrics_ReplayOverflow(t *testing.T) {
	mr := miniredis.RunT(t)
	reg := metrics.NewRegistry()
	sub := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		InstanceID:           "overflow",
		MaxReplayBufferBytes: 256,
		Metrics:              reg,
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

	if _, err := sub.WithReplay(rec, req, hook, "news"); err == nil {
		t.Fatal("WithReplay succeeded with overflowed replay buffer")
	}

	labels := map[string]string{"instance": "overflow"}
	if got := sub.Stats().ReplayOverflows; got != 1 {
		t.Fatalf("Stats().ReplayOverflows = %d, want 1", got)
	}
	if got := metricCounterValue(t, reg, metricReplayOverflows, labels); got != 1 {
		t.Fatalf("%s = %v, want 1", metricReplayOverflows, got)
	}
	if got := metricGaugeValue(t, reg, metricReplayBuffer, labels); got != 0 {
		t.Fatalf("%s = %v, want 0 after cleanup", metricReplayBuffer, got)
	}
	if got := metricGaugeValue(t, reg, metricConnections, labels); got != 0 {
		t.Fatalf("%s = %v, want 0 after cleanup", metricConnections, got)
	}
}

func TestReplayer_Metrics(t *testing.T) {
	mr := miniredis.RunT(t)
	reg := metrics.NewRegistry()
	r := NewReplayer(newTestRedisClient(t, mr.Addr()), ReplayerConfig{Metrics: reg})

	labels := map[string]string{"stream": r.key, "topic": r.topic}
	first := r.Store(zsse.Event{Data: []byte("one")})
	r.Store(zsse.Event{Data: []byte("two")})
	if got := metricCounterValue(t, reg, metricStored, labels); got != 2 {
		t.Fatalf("%s = %v, want 2", metricStored, got)
	}

	if _, err := r.Replay("", func(zsse.Event) error { return nil }); err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if got := metricCounterValue(t, reg, metricReplayed, labels); got != 2 {
		t.Fatalf("%s = %v, want 2", metricReplayed, got)
	}

	if _, err := r.Replay(first.ID, func(zsse.Event) error { return nil }); err != nil {
		t.Fatalf("Replay after ID: %v", err)
	}
	if got := metricCounterValue(t, reg, metricReplayed, labels); got != 3 {
		t.Fatalf("%s = %v, want 3", metricReplayed, got)
	}
}

func TestMetrics_ErrorAndDropCounters(t *testing.T) {
	mr := miniredis.RunT(t)
	reg := metrics.NewRegistry()

	b := newTestBroadcaster(t, newTestRedisClient(t, mr.Addr()), Config{
		InstanceID: "counters",
		Metrics:    reg,
	})
	b.incPublishErrors()
	b.incDecodeErrors()
	b.incDropped()
	b.incChannelCloses()

	labels := map[string]string{"instance": "counters"}
	for name, want := range map[string]float64{
		metricPublishErrors: 1,
		metricDecodeErrors:  1,
		metricDropped:       1,
		metricChannelCloses: 1,
	} {
		if got := metricCounterValue(t, reg, name, labels); got != want {
			t.Fatalf("%s = %v, want %v", name, got, want)
		}
	}
	if stats := b.Stats(); stats.PublishErrors != 1 || stats.DecodeErrors != 1 || stats.Dropped != 1 || stats.ChannelCloses != 1 {
		t.Fatalf("Broadcaster Stats = %+v", stats)
	}

	r := NewReplayer(newTestRedisClient(t, mr.Addr()), ReplayerConfig{Metrics: reg})
	r.incStoreErrors()
	r.incReplayErrors()
	r.incDecodeErrors()
	r.incDropped()

	labels = map[string]string{"stream": r.key, "topic": r.topic}
	for name, want := range map[string]float64{
		metricStoreErrors:   1,
		metricReplayErrors:  1,
		metricReplayDecode:  1,
		metricReplayDropped: 1,
	} {
		if got := metricCounterValue(t, reg, name, labels); got != want {
			t.Fatalf("%s = %v, want %v", name, got, want)
		}
	}
	if stats := r.Stats(); stats.StoreErrors != 1 || stats.ReplayErrors != 1 || stats.DecodeErrors != 1 || stats.Dropped != 1 {
		t.Fatalf("Replayer Stats = %+v", stats)
	}
}
