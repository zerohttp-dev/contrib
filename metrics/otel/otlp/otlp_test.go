package otlp

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
)

type failingDetector struct{}

func (failingDetector) Detect(context.Context) (*resource.Resource, error) {
	return nil, errors.New("detector failed")
}

type fakeExporter struct {
	shutdownErr   error
	shutdownCount int
}

func (f *fakeExporter) Temporality(k sdkmetric.InstrumentKind) metricdata.Temporality {
	return sdkmetric.DefaultTemporalitySelector(k)
}

func (f *fakeExporter) Aggregation(k sdkmetric.InstrumentKind) sdkmetric.Aggregation {
	return sdkmetric.DefaultAggregationSelector(k)
}

func (f *fakeExporter) Export(context.Context, *metricdata.ResourceMetrics) error { return nil }
func (f *fakeExporter) ForceFlush(context.Context) error                          { return nil }
func (f *fakeExporter) Shutdown(context.Context) error {
	f.shutdownCount++
	return f.shutdownErr
}

func shutdownNow(t *testing.T, shutdown func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

func TestNewGRPCValidation(t *testing.T) {
	ctx := context.Background()
	if _, err := NewGRPC(ctx, Config{}); !errors.Is(err, ErrMissingServiceName) {
		t.Fatalf("missing service err = %v", err)
	}
	if _, err := NewGRPC(ctx, Config{ServiceName: "svc", Insecure: true, TLSConfig: &tls.Config{}}); !errors.Is(err, ErrConflictingTLS) {
		t.Fatalf("tls conflict err = %v", err)
	}
	if _, err := NewGRPC(ctx, Config{ServiceName: "svc", Compression: "zstd"}); err == nil {
		t.Fatal("invalid compression should fail")
	}
}

func TestNewHTTPValidation(t *testing.T) {
	ctx := context.Background()
	if _, err := NewHTTP(ctx, Config{}); !errors.Is(err, ErrMissingServiceName) {
		t.Fatalf("missing service err = %v", err)
	}
	if _, err := NewHTTP(ctx, Config{ServiceName: "svc", Insecure: true, TLSConfig: &tls.Config{}}); !errors.Is(err, ErrConflictingTLS) {
		t.Fatalf("tls conflict err = %v", err)
	}
	if _, err := NewHTTP(ctx, Config{ServiceName: "svc", Compression: "zstd"}); err == nil {
		t.Fatal("invalid compression should fail")
	}
}

func TestNewHTTPOptions(t *testing.T) {
	before := otel.GetMeterProvider()
	t.Cleanup(func() { otel.SetMeterProvider(before) })

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	provider, err := NewHTTP(context.Background(), Config{
		ServiceName:        "test-service",
		EndpointURL:        server.URL + "/v1/metrics",
		Headers:            map[string]string{"x-test": "v"},
		Compression:        "gzip",
		ResourceAttributes: []attribute.KeyValue{attribute.String("deployment.environment", "test")},
		Interval:           time.Hour,
		Timeout:            2 * time.Second,
		TemporalitySelector: func(sdkmetric.InstrumentKind) metricdata.Temporality {
			return metricdata.DeltaTemporality
		},
		CardinalityLimit:  new(100),
		SetGlobalProvider: true,
	})
	if err != nil {
		t.Fatalf("NewHTTP: %v", err)
	}
	if provider.MeterProvider == nil || provider.Reader == nil {
		t.Fatalf("provider fields = %+v", provider)
	}
	if otel.GetMeterProvider() != before && provider.MeterProvider == nil {
		t.Fatal("global provider not set")
	}
	if otel.GetMeterProvider() == before {
		t.Fatal("SetGlobalProvider did not install provider")
	}
	shutdownNow(t, provider.Shutdown)
}

func TestNewGRPCOptions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	provider, err := NewGRPC(ctx, Config{
		ServiceName: "test-service",
		EndpointURL: "http://localhost:4317",
		Insecure:    true,
		Headers:     map[string]string{"x-test": "v"},
		Compression: "gzip",
		Interval:    time.Hour,
		Timeout:     10 * time.Millisecond,
		TemporalitySelector: func(sdkmetric.InstrumentKind) metricdata.Temporality {
			return metricdata.DeltaTemporality
		},
		GatherReader: new(false),
	})
	if err != nil {
		t.Fatalf("NewGRPC: %v", err)
	}
	if provider.Reader != nil {
		t.Fatal("Reader should be nil when GatherReader is false")
	}
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelShutdown()
	_ = provider.Shutdown(shutdownCtx)
}

func TestNewGRPCNoneCompressionAndResourceOverride(t *testing.T) {
	res := resource.NewSchemaless(attribute.String("service.name", "explicit"))
	provider, err := NewGRPC(context.Background(), Config{
		Resource:    res,
		Endpoint:    "localhost:4317",
		Insecure:    true,
		Compression: "none",
		Timeout:     10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewGRPC: %v", err)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_ = provider.Shutdown(shutdownCtx)
}

func TestNewHTTPResourceDetectorError(t *testing.T) {
	_, err := NewHTTP(context.Background(), Config{
		ServiceName:       "svc",
		Endpoint:          "localhost:4318",
		Insecure:          true,
		ResourceDetectors: []resource.Detector{failingDetector{}},
	})
	if err == nil || !contains(err.Error(), "create resource") {
		t.Fatalf("resource detector err = %v", err)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestBuildResourceOverride(t *testing.T) {
	res := resource.NewSchemaless(attribute.String("service.name", "explicit"))
	got, err := buildResource(context.Background(), Config{Resource: res})
	if err != nil {
		t.Fatalf("buildResource: %v", err)
	}
	if got != res {
		t.Fatal("Resource should take precedence")
	}
	_, err = buildResource(context.Background(), Config{
		ServiceName:       "svc",
		ResourceDetectors: []resource.Detector{failingDetector{}},
	})
	if err == nil || !contains(err.Error(), "detector failed") {
		t.Fatalf("detector err = %v", err)
	}
}

func TestProviderShutdownIdempotent(t *testing.T) {
	sentinel := errors.New("shutdown failed")
	exp := &fakeExporter{shutdownErr: sentinel}
	reader := sdkmetric.NewPeriodicReader(exp, sdkmetric.WithInterval(time.Hour))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	p := &Provider{MeterProvider: mp}

	if err := p.Shutdown(context.Background()); !errors.Is(err, sentinel) {
		t.Fatalf("first Shutdown err = %v", err)
	}
	if err := p.Shutdown(context.Background()); !errors.Is(err, sentinel) {
		t.Fatalf("second Shutdown err = %v", err)
	}
	if exp.shutdownCount != 1 {
		t.Fatalf("exporter shutdown count = %d, want 1", exp.shutdownCount)
	}
	var nilProvider *Provider
	if err := nilProvider.Shutdown(context.Background()); err != nil {
		t.Fatalf("nil provider Shutdown = %v", err)
	}
}

func TestNewProviderExtraReadersAndGatherReader(t *testing.T) {
	extra := sdkmetric.NewManualReader()
	exp := &fakeExporter{}
	p, err := newProvider(context.Background(), Config{
		ServiceName:  "svc",
		ExtraReaders: []sdkmetric.Reader{extra, nil},
	}, exp)
	if err != nil {
		t.Fatalf("newProvider: %v", err)
	}
	if p.Reader == nil {
		t.Fatal("default GatherReader should be attached")
	}
	ctx := context.Background()
	counter, err := p.MeterProvider.Meter("extra-scope").Float64Counter("extra_counter")
	if err != nil {
		t.Fatalf("counter: %v", err)
	}
	counter.Add(ctx, 1)

	var rm metricdata.ResourceMetrics
	if err := extra.Collect(ctx, &rm); err != nil {
		t.Fatalf("extra Collect: %v", err)
	}
	if !hasMetric(rm, "extra_counter") {
		t.Fatalf("extra reader did not receive metric: %+v", rm)
	}
	var gatherRM metricdata.ResourceMetrics
	if err := p.Reader.Collect(ctx, &gatherRM); err != nil {
		t.Fatalf("reader Collect: %v", err)
	}
	if !hasMetric(gatherRM, "extra_counter") {
		t.Fatalf("gather reader did not receive metric: %+v", gatherRM)
	}
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

func hasMetric(rm metricdata.ResourceMetrics, name string) bool {
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				return true
			}
		}
	}
	return false
}

func TestNewProviderGatherReaderDisabled(t *testing.T) {
	p, err := newProvider(context.Background(), Config{
		ServiceName:  "svc",
		GatherReader: new(false),
	}, &fakeExporter{})
	if err != nil {
		t.Fatalf("newProvider: %v", err)
	}
	if p.Reader != nil {
		t.Fatal("Reader should be nil when GatherReader is false")
	}
	_ = p.Shutdown(context.Background())
}

func TestNewProviderCardinalityLimit(t *testing.T) {
	recordTwo := func(limit *int) []metricdata.DataPoint[float64] {
		p, err := newProvider(context.Background(), Config{
			ServiceName:      "svc",
			CardinalityLimit: limit,
		}, &fakeExporter{})
		if err != nil {
			t.Fatalf("newProvider: %v", err)
		}
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		c, err := p.MeterProvider.Meter("limit-scope").Float64Counter("limit_counter")
		if err != nil {
			t.Fatalf("counter: %v", err)
		}
		c.Add(context.Background(), 1, metric.WithAttributes(attribute.String("k", "a")))
		c.Add(context.Background(), 1, metric.WithAttributes(attribute.String("k", "b")))
		var rm metricdata.ResourceMetrics
		if err := p.Reader.Collect(context.Background(), &rm); err != nil {
			t.Fatalf("Collect: %v", err)
		}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.Name == "limit_counter" {
					return m.Data.(metricdata.Sum[float64]).DataPoints
				}
			}
		}
		t.Fatalf("metric not found: %+v", rm)
		return nil
	}

	unlimited := recordTwo(new(0))
	if len(unlimited) != 2 {
		t.Fatalf("unlimited datapoints = %d", len(unlimited))
	}
	for _, dp := range unlimited {
		if dp.Attributes.HasValue("otel.metric.overflow") {
			t.Fatal("unexpected overflow with zero limit")
		}
	}
	limited := recordTwo(new(1))
	overflow := false
	for _, dp := range limited {
		v, ok := dp.Attributes.Value("otel.metric.overflow")
		if ok && v.AsBool() {
			overflow = true
		}
	}
	if !overflow {
		t.Fatalf("expected overflow datapoint with limit 1: %+v", limited)
	}
}

func TestNewProviderSetGlobalProvider(t *testing.T) {
	before := otel.GetMeterProvider()
	t.Cleanup(func() { otel.SetMeterProvider(before) })

	p, err := newProvider(context.Background(), Config{ServiceName: "svc", SetGlobalProvider: true}, &fakeExporter{})
	if err != nil {
		t.Fatalf("newProvider: %v", err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	if otel.GetMeterProvider() != p.MeterProvider {
		t.Fatal("provider not installed globally")
	}
}

func TestNewProviderCardinalityAndResource(t *testing.T) {
	res := resource.NewSchemaless(attribute.String("service.name", "explicit"))
	p, err := newProvider(context.Background(), Config{
		Resource:    res,
		ServiceName: "ignored",
	}, &fakeExporter{})
	if err != nil {
		t.Fatalf("newProvider: %v", err)
	}
	if p.MeterProvider == nil {
		t.Fatal("nil MeterProvider")
	}
	_ = p.Shutdown(context.Background())
}

func TestNewGRPCResourceDetectorError(t *testing.T) {
	_, err := NewGRPC(context.Background(), Config{
		ServiceName:       "svc",
		Endpoint:          "localhost:4317",
		Insecure:          true,
		ResourceDetectors: []resource.Detector{failingDetector{}},
	})
	if err == nil || !contains(err.Error(), "detector failed") {
		t.Fatalf("resource detector err = %v", err)
	}
}

type staticDetector struct{}

func (staticDetector) Detect(context.Context) (*resource.Resource, error) {
	return resource.NewSchemaless(attribute.String("detector", "ok")), nil
}

func TestNewOptionsAdditionalBranches(t *testing.T) {
	shortCtx := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 50*time.Millisecond)
	}
	p, err := NewHTTP(context.Background(), Config{
		ServiceName:  "svc",
		Endpoint:     "localhost:4318",
		Insecure:     true,
		Compression:  "none",
		GatherReader: new(false),
	})
	if err != nil {
		t.Fatalf("NewHTTP endpoint/insecure: %v", err)
	}
	ctx, cancel := shortCtx()
	_ = p.Shutdown(ctx)
	cancel()

	p, err = NewHTTP(context.Background(), Config{
		ServiceName:       "svc",
		Endpoint:          "localhost:4318",
		TLSConfig:         &tls.Config{},
		ResourceDetectors: []resource.Detector{staticDetector{}},
	})
	if err != nil {
		t.Fatalf("NewHTTP tls/detector: %v", err)
	}
	ctx, cancel = shortCtx()
	_ = p.Shutdown(ctx)
	cancel()

	p, err = NewGRPC(context.Background(), Config{
		ServiceName: "svc",
		Endpoint:    "localhost:4317",
		TLSConfig:   &tls.Config{},
	})
	if err != nil {
		t.Fatalf("NewGRPC tls: %v", err)
	}
	ctx, cancel = shortCtx()
	_ = p.Shutdown(ctx)
	cancel()
}

func TestNewProviderResourceError(t *testing.T) {
	_, err := newProvider(context.Background(), Config{
		ServiceName:       "svc",
		ResourceDetectors: []resource.Detector{failingDetector{}},
	}, &fakeExporter{})
	if err == nil || !contains(err.Error(), "detector failed") {
		t.Fatalf("resource detector err = %v", err)
	}
}
