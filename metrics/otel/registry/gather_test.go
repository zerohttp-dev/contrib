package registry

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
)

func TestGatherCumulativeSnapshots(t *testing.T) {
	reg, _ := newTestRegistry(t, RegistryConfig{})
	c := reg.Counter("c")
	c.Add(1)
	if m := metricForLabels(t, familyByName(t, reg.Gather(), "c"), map[string]string{}); m.Counter != 1 {
		t.Fatalf("first gather = %v", m.Counter)
	}
	c.Add(2)
	if m := metricForLabels(t, familyByName(t, reg.Gather(), "c"), map[string]string{}); m.Counter != 3 {
		t.Fatalf("second gather = %v, want cumulative 3", m.Counter)
	}
}

func TestGatherFamilyDetailsAndHistogramBuckets(t *testing.T) {
	reg, _ := newTestRegistry(t, RegistryConfig{})
	if _, err := reg.RegisterCounter("counter_total", "Counter help", "method"); err != nil {
		t.Fatalf("RegisterCounter: %v", err)
	}
	reg.Counter("counter_total", "method").WithLabelValues("GET").Add(2)
	reg.Gauge("gauge").Set(3)
	h, err := reg.RegisterHistogram("latency", "Latency help", []float64{0.1, 0.5, 1}, "method")
	if err != nil {
		t.Fatalf("RegisterHistogram: %v", err)
	}
	hh := h.WithLabelValues("GET")
	for _, v := range []float64{0.05, 0.2, 0.7, 2} {
		hh.Observe(v)
	}

	families := reg.Gather()
	if len(families) != 3 {
		t.Fatalf("families = %v", familyNames(families))
	}
	if !sortNames(familyNames(families)) {
		t.Fatalf("families not sorted: %v", familyNames(families))
	}
	cf := familyByName(t, families, "counter_total")
	if cf.Help != "Counter help" || cf.Type != zhmetrics.CounterType || !slices.Equal(cf.LabelNames, []string{"method"}) {
		t.Fatalf("counter family = %+v", cf)
	}
	cm := metricForLabels(t, cf, map[string]string{"method": "GET"})
	if cm.Counter != 2 || cm.Labels == nil {
		t.Fatalf("counter metric = %+v", cm)
	}
	gf := familyByName(t, families, "gauge")
	if gf.Help != "Current gauge" || gf.Type != zhmetrics.GaugeType {
		t.Fatalf("gauge family = %+v", gf)
	}
	gm := metricForLabels(t, gf, map[string]string{})
	if gm.Gauge != 3 || gm.Labels == nil {
		t.Fatalf("gauge metric = %+v", gm)
	}
	hf := familyByName(t, families, "latency")
	if hf.Help != "Latency help" || hf.Type != zhmetrics.HistogramType || !slices.Equal(hf.LabelNames, []string{"method"}) {
		t.Fatalf("histogram family = %+v", hf)
	}
	hm := metricForLabels(t, hf, map[string]string{"method": "GET"})
	if hm.Histogram == nil {
		t.Fatalf("histogram metric = %+v", hm)
	}
	wantBuckets := map[float64]uint64{0.1: 1, 0.5: 2, 1: 3}
	if len(hm.Histogram.Buckets) != len(wantBuckets) {
		t.Fatalf("buckets = %v", hm.Histogram.Buckets)
	}
	for bound, want := range wantBuckets {
		if got := hm.Histogram.Buckets[bound]; got != want {
			t.Fatalf("bucket %v = %d, want %d", bound, got, want)
		}
	}
	if hm.Histogram.Count != 4 || math.Abs(hm.Histogram.Sum-2.95) > 1e-9 {
		t.Fatalf("hist count/sum = %d/%v", hm.Histogram.Count, hm.Histogram.Sum)
	}
}

func sortNames(names []string) bool {
	for i := 1; i < len(names); i++ {
		if names[i] < names[i-1] {
			return false
		}
	}
	return true
}

func TestGatherChangedBoundsViaView(t *testing.T) {
	view := sdkmetric.NewView(
		sdkmetric.Instrument{Name: "view_hist"},
		sdkmetric.Stream{Aggregation: sdkmetric.AggregationExplicitBucketHistogram{Boundaries: []float64{1, 2}}},
	)
	reg, _ := newTestRegistry(t, RegistryConfig{}, sdkmetric.WithView(view))
	h := reg.Histogram("view_hist", []float64{0.5, 1}, "l")
	h.WithLabelValues("recorded").Observe(1.5)
	h.WithLabelValues("unrecorded")

	f := familyByName(t, reg.Gather(), "view_hist")
	recorded := metricForLabels(t, f, map[string]string{"l": "recorded"})
	if recorded.Histogram == nil || recorded.Histogram.Count != 1 {
		t.Fatalf("recorded histogram = %+v", recorded.Histogram)
	}
	if !slices.Equal(sortedBucketKeys(recorded.Histogram.Buckets), []float64{1, 2}) {
		t.Fatalf("recorded bounds = %v", sortedBucketKeys(recorded.Histogram.Buckets))
	}
	if recorded.Histogram.Buckets[1] != 0 || recorded.Histogram.Buckets[2] != 1 {
		t.Fatalf("recorded bucket counts = %v", recorded.Histogram.Buckets)
	}
	unrecorded := metricForLabels(t, f, map[string]string{"l": "unrecorded"})
	if unrecorded.Histogram == nil || !slices.Equal(sortedBucketKeys(unrecorded.Histogram.Buckets), []float64{1, 2}) {
		t.Fatalf("unrecorded bounds = %+v", unrecorded.Histogram)
	}
}

func sortedBucketKeys(buckets map[float64]uint64) []float64 {
	keys := make([]float64, 0, len(buckets))
	for b := range buckets {
		keys = append(keys, b)
	}
	slices.Sort(keys)
	return keys
}

func TestGatherOverflowDatapointsSkipped(t *testing.T) {
	unlimited := 0
	reg, _ := newTestRegistry(t, RegistryConfig{MaxCardinality: &unlimited}, sdkmetric.WithCardinalityLimit(2))
	c := reg.Counter("c", "l")
	c.WithLabelValues("a").Inc()
	c.WithLabelValues("b").Inc()

	f := familyByName(t, reg.Gather(), "c")
	if len(f.Metrics) != 2 {
		t.Fatalf("metrics = %+v", f.Metrics)
	}
	for _, m := range f.Metrics {
		if _, ok := m.Labels["otel.metric.overflow"]; ok {
			t.Fatalf("overflow label leaked: %v", m.Labels)
		}
	}
	if m := metricForLabels(t, f, map[string]string{"l": "a"}); m.Counter != 1 {
		t.Fatalf("a = %v", m.Counter)
	}
	if m := metricForLabels(t, f, map[string]string{"l": "b"}); m.Counter != 0 {
		t.Fatalf("overflowed b synthesized zero = %v", m.Counter)
	}
}

func TestGatherUnsupportedExponentialHistogram(t *testing.T) {
	view := sdkmetric.NewView(
		sdkmetric.Instrument{Name: "exp_hist"},
		sdkmetric.Stream{Aggregation: sdkmetric.AggregationBase2ExponentialHistogram{MaxSize: 20}},
	)
	reg, _ := newTestRegistry(t, RegistryConfig{}, sdkmetric.WithView(view))
	reg.Histogram("exp_hist", []float64{1}).Observe(0.5)
	families, err := reg.GatherContext(context.Background())
	if !errors.Is(err, ErrUnsupportedAggregation) {
		t.Fatalf("GatherContext err = %v, families = %v", err, familyNames(families))
	}
	if len(reg.Gather()) != 0 {
		t.Fatal("Gather should return no families")
	}
}

func TestGatherDropViewError(t *testing.T) {
	view := sdkmetric.NewView(
		sdkmetric.Instrument{Name: "dropped"},
		sdkmetric.Stream{Aggregation: sdkmetric.AggregationDrop{}},
	)
	reg, _ := newTestRegistry(t, RegistryConfig{}, sdkmetric.WithView(view))
	reg.Counter("dropped").Inc()
	if _, err := reg.GatherContext(context.Background()); !errors.Is(err, ErrUnsupportedAggregation) {
		t.Fatalf("GatherContext err = %v", err)
	}
}

func TestGatherDeltaReaderError(t *testing.T) {
	reader := sdkmetric.NewManualReader(sdkmetric.WithTemporalitySelector(
		func(sdkmetric.InstrumentKind) metricdata.Temporality { return metricdata.DeltaTemporality },
	))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	reg, err := NewRegistry(RegistryConfig{MeterProvider: mp, Reader: reader, InstrumentationName: "delta-scope"})
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	reg.Counter("c").Inc()
	reg.Histogram("h", []float64{1}).Observe(0.5)
	_, err = reg.GatherContext(context.Background())
	if !errors.Is(err, ErrNonCumulativeReader) {
		t.Fatalf("GatherContext err = %v", err)
	}
}

type fakeReader struct {
	rm        metricdata.ResourceMetrics
	err       error
	onCollect func(context.Context)
	ctx       context.Context
}

func (f *fakeReader) Collect(ctx context.Context, rm *metricdata.ResourceMetrics) error {
	f.ctx = ctx
	if f.onCollect != nil {
		f.onCollect(ctx)
	}
	if f.err != nil {
		return f.err
	}
	*rm = f.rm
	return nil
}

func fakeScopeMetrics(name string, metrics ...metricdata.Metrics) metricdata.ResourceMetrics {
	return metricdata.ResourceMetrics{
		ScopeMetrics: []metricdata.ScopeMetrics{{
			Scope:   instrumentation.Scope{Name: name},
			Metrics: metrics,
		}},
	}
}

func newFakeRegistry(t *testing.T, reader MetricReader) *Registry {
	t.Helper()
	reg, err := NewRegistry(RegistryConfig{Reader: reader, InstrumentationName: "fake-scope"})
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	return reg
}

func TestGatherFakeReaderErrorsAndPartial(t *testing.T) {
	t.Run("reader error", func(t *testing.T) {
		reader := &fakeReader{err: errors.New("collect failed")}
		reg := newFakeRegistry(t, reader)
		reg.Counter("c")
		if _, err := reg.GatherContext(context.Background()); err == nil || err.Error() != "collect failed" {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("unsupported gauge as counter and partial families", func(t *testing.T) {
		reader := &fakeReader{rm: fakeScopeMetrics("fake-scope",
			metricdata.Metrics{Name: "a", Data: metricdata.Sum[float64]{
				Temporality: metricdata.CumulativeTemporality,
				IsMonotonic: true,
				DataPoints:  []metricdata.DataPoint[float64]{{Value: 1}},
			}},
			metricdata.Metrics{Name: "b", Data: metricdata.Gauge[float64]{
				DataPoints: []metricdata.DataPoint[float64]{{Value: 2}},
			}},
		)}
		reg := newFakeRegistry(t, reader)
		reg.Counter("a")
		reg.Counter("b")
		families, err := reg.GatherContext(context.Background())
		if !errors.Is(err, ErrUnsupportedAggregation) {
			t.Fatalf("err = %v", err)
		}
		if len(families) != 1 || families[0].Name != "a" {
			t.Fatalf("partial families = %v", familyNames(families))
		}
		if got := reg.Gather(); len(got) != 1 || got[0].Name != "a" {
			t.Fatalf("Gather partial = %v", familyNames(got))
		}
	})

	t.Run("non monotonic sum", func(t *testing.T) {
		reader := &fakeReader{rm: fakeScopeMetrics("fake-scope",
			metricdata.Metrics{Name: "c", Data: metricdata.Sum[float64]{
				Temporality: metricdata.CumulativeTemporality,
				IsMonotonic: false,
				DataPoints:  []metricdata.DataPoint[float64]{{Value: 1}},
			}},
		)}
		reg := newFakeRegistry(t, reader)
		reg.Counter("c")
		if _, err := reg.GatherContext(context.Background()); !errors.Is(err, ErrUnsupportedAggregation) {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("summary unsupported", func(t *testing.T) {
		reader := &fakeReader{rm: fakeScopeMetrics("fake-scope",
			metricdata.Metrics{Name: "g", Data: metricdata.Summary{DataPoints: []metricdata.SummaryDataPoint{{}}}},
		)}
		reg := newFakeRegistry(t, reader)
		reg.Gauge("g")
		if _, err := reg.GatherContext(context.Background()); !errors.Is(err, ErrUnsupportedAggregation) {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("malformed histogram", func(t *testing.T) {
		reader := &fakeReader{rm: fakeScopeMetrics("fake-scope",
			metricdata.Metrics{Name: "h", Data: metricdata.Histogram[float64]{
				Temporality: metricdata.CumulativeTemporality,
				DataPoints: []metricdata.HistogramDataPoint[float64]{{
					Bounds:       []float64{1, 2},
					BucketCounts: []uint64{1, 2},
				}},
			}},
		)}
		reg := newFakeRegistry(t, reader)
		reg.Histogram("h", []float64{1, 2})
		if _, err := reg.GatherContext(context.Background()); err == nil {
			t.Fatal("expected malformed histogram error")
		}
	})

	t.Run("zero length bounds", func(t *testing.T) {
		reader := &fakeReader{rm: fakeScopeMetrics("fake-scope",
			metricdata.Metrics{Name: "h", Data: metricdata.Histogram[float64]{
				Temporality: metricdata.CumulativeTemporality,
				DataPoints: []metricdata.HistogramDataPoint[float64]{{
					Bounds:       nil,
					BucketCounts: []uint64{1},
				}},
			}},
		)}
		reg := newFakeRegistry(t, reader)
		reg.Histogram("h", []float64{1})
		if _, err := reg.GatherContext(context.Background()); err == nil {
			t.Fatal("expected zero-length bounds error")
		}
	})

	t.Run("unregistered and other scope ignored", func(t *testing.T) {
		reader := &fakeReader{rm: metricdata.ResourceMetrics{
			ScopeMetrics: []metricdata.ScopeMetrics{
				{
					Scope: instrumentation.Scope{Name: "fake-scope"},
					Metrics: []metricdata.Metrics{
						{Name: "c", Data: metricdata.Sum[float64]{Temporality: metricdata.CumulativeTemporality, IsMonotonic: true, DataPoints: []metricdata.DataPoint[float64]{{Value: 4}}}},
						{Name: "unregistered", Data: metricdata.Gauge[float64]{DataPoints: []metricdata.DataPoint[float64]{{Value: 1}}}},
					},
				},
				{
					Scope: instrumentation.Scope{Name: "other-scope"},
					Metrics: []metricdata.Metrics{
						{Name: "c", Data: metricdata.Sum[float64]{Temporality: metricdata.CumulativeTemporality, IsMonotonic: true, DataPoints: []metricdata.DataPoint[float64]{{Value: 99}}}},
					},
				},
			},
		}}
		reg := newFakeRegistry(t, reader)
		reg.Counter("c")
		families, err := reg.GatherContext(context.Background())
		if err != nil {
			t.Fatalf("GatherContext: %v", err)
		}
		m := metricForLabels(t, familyByName(t, families, "c"), map[string]string{})
		if m.Counter != 4 {
			t.Fatalf("counter = %v, want 4 (other scope ignored)", m.Counter)
		}
	})

	t.Run("collector ordering and panic", func(t *testing.T) {
		var order []string
		reader := &fakeReader{
			rm: fakeScopeMetrics("fake-scope"),
			onCollect: func(context.Context) {
				order = append(order, "reader")
			},
		}
		reg := newFakeRegistry(t, reader)
		reg.Counter("c")
		reg.RegisterCollector(&orderCollector{onCollect: func() { order = append(order, "collector") }})
		if _, err := reg.GatherContext(context.Background()); err != nil {
			t.Fatalf("GatherContext: %v", err)
		}
		if !slices.Equal(order, []string{"collector", "reader"}) {
			t.Fatalf("order = %v", order)
		}
		reg.RegisterCollector(&orderCollector{onCollect: func() { panic("collector boom") }})
		func() {
			defer func() {
				if rvr := recover(); rvr != "collector boom" {
					t.Fatalf("panic = %v", rvr)
				}
			}()
			reg.Gather()
		}()
	})

	t.Run("context forwarded and handler 500", func(t *testing.T) {
		reader := &fakeReader{rm: fakeScopeMetrics("fake-scope")}
		reg := newFakeRegistry(t, reader)
		type ctxKey string
		ctx := context.WithValue(context.Background(), ctxKey("k"), "v")
		bound := zhmetrics.BindContext(ctx, reg)
		gatherer, ok := bound.(zhmetrics.ContextGatherer)
		if !ok {
			t.Fatal("bound registry does not implement ContextGatherer")
		}
		if _, err := gatherer.GatherContext(ctx); err != nil {
			t.Fatalf("GatherContext: %v", err)
		}
		if reader.ctx.Value(ctxKey("k")) != "v" {
			t.Fatal("context not forwarded to reader")
		}

		failing := newFakeRegistry(t, &fakeReader{err: errors.New("boom")})
		rec := httptest.NewRecorder()
		zhmetrics.Handler(failing).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("handler status = %d", rec.Code)
		}
	})
}

type orderCollector struct{ onCollect func() }

func (c *orderCollector) Collect() { c.onCollect() }

func TestGatherLabelSetAttributeConversion(t *testing.T) {
	reader := &fakeReader{rm: fakeScopeMetrics("fake-scope",
		metricdata.Metrics{Name: "c", Data: metricdata.Sum[float64]{
			Temporality: metricdata.CumulativeTemporality,
			IsMonotonic: true,
			DataPoints: []metricdata.DataPoint[float64]{{
				Attributes: attribute.NewSet(attribute.String("method", "GET"), attribute.String("route", "/x")),
				Value:      5,
			}},
		}},
	)}
	reg := newFakeRegistry(t, reader)
	reg.Counter("c", "method", "route")
	families, err := reg.GatherContext(context.Background())
	if err != nil {
		t.Fatalf("GatherContext: %v", err)
	}
	m := metricForLabels(t, familyByName(t, families, "c"), map[string]string{"method": "GET", "route": "/x"})
	if m.Counter != 5 {
		t.Fatalf("counter = %v", m.Counter)
	}
}
