package registry

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

type blockingProvider struct {
	metric.MeterProvider
	meter metric.Meter
}

func (p blockingProvider) Meter(string, ...metric.MeterOption) metric.Meter { return p.meter }

type blockingMeter struct {
	metric.Meter
	started chan struct{}
	release chan struct{}
}

func (m blockingMeter) Float64Counter(name string, opts ...metric.Float64CounterOption) (metric.Float64Counter, error) {
	c, err := m.Meter.Float64Counter(name, opts...)
	if err != nil {
		return nil, err
	}
	return blockingCounter{Float64Counter: c, started: m.started, release: m.release}, nil
}

type blockingCounter struct {
	metric.Float64Counter
	started chan struct{}
	release chan struct{}
}

func (c blockingCounter) Add(ctx context.Context, incr float64, opts ...metric.AddOption) {
	close(c.started)
	<-c.release
	c.Float64Counter.Add(ctx, incr, opts...)
}

func TestGatherDuringFirstRecordingDoesNotError(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	started := make(chan struct{})
	release := make(chan struct{})
	reg, err := NewRegistry(RegistryConfig{
		MeterProvider:       blockingProvider{MeterProvider: mp, meter: blockingMeter{Meter: mp.Meter("blocking-scope"), started: started, release: release}},
		Reader:              reader,
		InstrumentationName: "blocking-scope",
	})
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}

	counter := reg.Counter("c")
	done := make(chan struct{})
	go func() {
		defer close(done)
		counter.Inc()
	}()
	<-started

	families, err := reg.GatherContext(context.Background())
	if err != nil {
		t.Fatalf("Gather during first recording returned error: %v", err)
	}
	if got := metricForLabels(t, familyByName(t, families, "c"), map[string]string{}); got.Counter != 0 {
		t.Fatalf("counter during first recording = %v, want zero", got.Counter)
	}

	close(release)
	<-done
	families, err = reg.GatherContext(context.Background())
	if err != nil {
		t.Fatalf("Gather after recording: %v", err)
	}
	if got := metricForLabels(t, familyByName(t, families, "c"), map[string]string{}); got.Counter != 1 {
		t.Fatalf("counter after recording = %v, want 1", got.Counter)
	}
}
