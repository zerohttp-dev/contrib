package registry

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
	zhtrace "go.zerohttp.dev/zerohttp/v2/trace"
)

func TestRegistryAllHandleMethods(t *testing.T) {
	reg, _ := newTestRegistry(t, RegistryConfig{})

	c := reg.Counter("c", "l").WithLabelValues("a")
	c.WithLabelValues("other").Inc()
	c.Add(2)
	if cc, ok := c.(zhmetrics.ContextCounter); ok {
		cc.IncContext(context.Background())
		cc.AddContext(context.Background(), 3)
	} else {
		t.Fatal("counter handle missing ContextCounter")
	}

	g := reg.Gauge("g", "l").WithLabelValues("a")
	g.WithLabelValues("other").Inc()
	g.Inc()
	g.Dec()
	g.Set(2)
	g.Add(1)
	g.Sub(0.5)
	gc := g.(zhmetrics.ContextGauge)
	gc.IncContext(context.Background())
	gc.DecContext(context.Background())
	gc.SetContext(context.Background(), 3)
	gc.AddContext(context.Background(), 2)
	gc.SubContext(context.Background(), 1)
	// Overflow the current value so mutate's invalid-result branch runs.
	gc.SetContext(context.Background(), math.MaxFloat64)
	gc.AddContext(context.Background(), math.MaxFloat64)

	h := reg.Histogram("h", []float64{1}, "l").WithLabelValues("a")
	h.WithLabelValues("other").Observe(0.5)
	h.Observe(0.5)
	h.(zhmetrics.ContextHistogram).ObserveContext(context.Background(), 0.25)

	// Direct vector handle methods.
	vc := reg.Counter("vc", "l").(*counterVecHandle)
	vc.Inc()
	vc.Add(2)
	vc.IncContext(context.Background())
	vc.AddContext(context.Background(), 3)
	vc.WithLabelValues("a").Inc()

	vg := reg.Gauge("vg", "l").(*gaugeVecHandle)
	vg.Inc()
	vg.Dec()
	vg.Set(4)
	vg.Add(1)
	vg.Sub(1)
	vg.IncContext(context.Background())
	vg.DecContext(context.Background())
	vg.SetContext(context.Background(), 5)
	vg.AddContext(context.Background(), 1)
	vg.SubContext(context.Background(), 1)
	vg.WithLabelValues("a").Inc()

	vh := reg.Histogram("vh", []float64{1}, "l").(*histogramVecHandle)
	vh.Observe(0.5)
	vh.ObserveContext(context.Background(), 0.25)
	vh.WithLabelValues("a").Observe(0.1)

	families := reg.Gather()
	familyByName(t, families, "c")
	familyByName(t, families, "g")
	familyByName(t, families, "h")
}

func TestRegistryIgnoredStrictHandlesAndNoops(t *testing.T) {
	reg, _ := newTestRegistry(t, RegistryConfig{
		Ignore: []string{"ic", "ig", "ih"},
	})
	c, err := reg.RegisterCounter("ic", "help", "l")
	if err != nil {
		t.Fatalf("RegisterCounter ignored: %v", err)
	}
	if _, ok := c.(zhmetrics.ContextCounter); !ok {
		t.Fatal("noopCounter should implement ContextCounter")
	}
	c.Inc()
	c.Add(1)
	c.WithLabelValues("a").Inc()
	c.(zhmetrics.ContextCounter).IncContext(context.Background())
	c.(zhmetrics.ContextCounter).AddContext(context.Background(), 1)

	g, err := reg.RegisterGauge("ig", "help", "l")
	if err != nil {
		t.Fatalf("RegisterGauge ignored: %v", err)
	}
	g.Inc()
	g.Dec()
	g.Set(1)
	g.Add(1)
	g.Sub(1)
	g.WithLabelValues("a").Inc()
	gc := g.(zhmetrics.ContextGauge)
	gc.IncContext(context.Background())
	gc.DecContext(context.Background())
	gc.SetContext(context.Background(), 1)
	gc.AddContext(context.Background(), 1)
	gc.SubContext(context.Background(), 1)

	h, err := reg.RegisterHistogram("ih", "help", []float64{1}, "l")
	if err != nil {
		t.Fatalf("RegisterHistogram ignored: %v", err)
	}
	h.Observe(1)
	h.WithLabelValues("a").Observe(1)
	h.(zhmetrics.ContextHistogram).ObserveContext(context.Background(), 1)

	reg2, _ := newTestRegistry(t, RegistryConfig{MaxCardinality: new(0)})
	if _, err := reg2.RegisterGauge("sg", "help"); err != nil {
		t.Fatalf("RegisterGauge success: %v", err)
	}
	if _, err := reg2.RegisterHistogram("sh", "help", []float64{1}); err != nil {
		t.Fatalf("RegisterHistogram success: %v", err)
	}
}

func TestRegistryCardinalityDroppedHandles(t *testing.T) {
	limit := 1
	reg, _ := newTestRegistry(t, RegistryConfig{MaxCardinality: &limit})
	g := reg.Gauge("g", "l")
	g.WithLabelValues("a").Set(1)
	droppedG := g.WithLabelValues("b")
	droppedG.Inc()

	h := reg.Histogram("h", []float64{1}, "l")
	h.WithLabelValues("a").Observe(0.5)
	droppedH := h.WithLabelValues("b")
	droppedH.Observe(0.5)

	if got := len(reg.Gather()); got != 2 {
		t.Fatalf("families = %d", got)
	}
}

func TestRegistryVersionScope(t *testing.T) {
	reg, _ := newTestRegistry(t, RegistryConfig{
		InstrumentationName:    "custom-scope",
		InstrumentationVersion: "v1.2.3",
	})
	reg.Counter("c").Inc()
	if families := reg.Gather(); len(families) != 1 {
		t.Fatalf("families = %v", familyNames(families))
	}
}

func TestRegistryIdentityHelpers(t *testing.T) {
	var typed *countingCollector
	values := []any{
		nil,
		typed,
		(*countingCollector)(nil),
		(func())(nil),
		func() {},
		(chan int)(nil),
		(map[string]string)(nil),
		([]int)(nil),
		0,
		"x",
		struct{}{},
		&countingCollector{},
	}
	wantNil := []bool{true, true, true, true, false, true, true, true, false, false, false, false}
	for i, v := range values {
		if got := isNilInterface(v); got != wantNil[i] {
			t.Errorf("isNilInterface(%#v) = %v, want %v", v, got, wantNil[i])
		}
	}

	c1 := &countingCollector{}
	c2 := &countingCollector{}
	if !sameCollector(nil, nil) || sameCollector(nil, c1) || sameCollector(c1, nil) {
		t.Fatal("nil collector comparisons failed")
	}
	if !sameCollector(c1, c1) || sameCollector(c1, c2) {
		t.Fatal("pointer collector comparisons failed")
	}
	if sameCollector(sliceCollector{1}, sliceCollector{1}) {
		t.Fatal("uncomparable collectors should not compare equal")
	}
	if sameCollector(sliceCollector{1}, c1) {
		t.Fatal("different collector types should not be equal")
	}
}

func TestRegistryUtilityHelpers(t *testing.T) {
	buckets, err := normalizeBuckets(nil)
	if err != nil || len(buckets) != len(defaultBuckets) {
		t.Fatalf("normalizeBuckets(nil) = %v, %v", buckets, err)
	}
	if _, err := normalizeBuckets([]float64{0.1, 0.2}); err != nil {
		t.Fatalf("normalizeBuckets valid: %v", err)
	}

	if normalizeContext(context.Background()) == nil {
		t.Fatal("normalizeContext(background) nil")
	}
	var nilCtx context.Context
	if normalizeContext(nilCtx) == nil {
		t.Fatal("normalizeContext(nil) nil")
	}

	validNames := []string{"a", "http.server.request.duration", "a_b-c/d", "A1"}
	for _, n := range validNames {
		if !isValidOtelName(n) {
			t.Errorf("isValidOtelName(%q) = false", n)
		}
		if sanitizeOtelName(n) != n {
			t.Errorf("sanitizeOtelName(%q) = %q", n, sanitizeOtelName(n))
		}
	}
	invalidNames := []string{"", strings.Repeat("a", 256), "1abc", "http:requests", "_private", "a b"}
	for _, n := range invalidNames {
		if isValidOtelName(n) {
			t.Errorf("isValidOtelName(%q) = true", n)
		}
	}
	if got := sanitizeOtelName(""); got != "metric" {
		t.Errorf("sanitizeOtelName(empty) = %q", got)
	}
	if got := sanitizeOtelName("1abc"); got != "x_1abc" {
		t.Errorf("sanitizeOtelName(1abc) = %q", got)
	}
	if got := sanitizeOtelName("_private"); got != "x__private" {
		t.Errorf("sanitizeOtelName(_private) = %q", got)
	}
	if got := sanitizeOtelName("http:requests"); got != "http_requests" {
		t.Errorf("sanitizeOtelName(http:requests) = %q", got)
	}
	if got := sanitizeOtelName(strings.Repeat("a", 300)); len(got) != 255 {
		t.Errorf("sanitizeOtelName long length = %d", len(got))
	}

	if sameBounds(map[float64]uint64{1: 0, 2: 0}, []float64{1, 2}) != true {
		t.Fatal("sameBounds equal should be true")
	}
	if sameBounds(map[float64]uint64{1: 0}, []float64{1, 2}) != false {
		t.Fatal("sameBounds length mismatch should be false")
	}
	if sameBounds(map[float64]uint64{1: 0, 3: 0}, []float64{1, 2}) != false {
		t.Fatal("sameBounds missing key should be false")
	}

	labels, overflow := labelsFromAttributeSet(attribute.NewSet())
	if len(labels) != 0 || overflow {
		t.Fatalf("empty attr set = %v, %v", labels, overflow)
	}
	labels, overflow = labelsFromAttributeSet(attribute.NewSet(
		attribute.Bool("otel.metric.overflow", false),
		attribute.String("k", "v"),
	))
	if overflow || labels["k"] != "v" || len(labels) != 1 {
		t.Fatalf("false overflow set = %v, %v", labels, overflow)
	}
	_, overflow = labelsFromAttributeSet(attribute.NewSet(attribute.Bool("otel.metric.overflow", true)))
	if !overflow {
		t.Fatal("true overflow attr not detected")
	}

	ctx := context.Background()
	if got := exemplarContext(ctx); got != ctx {
		t.Fatal("background exemplar context changed")
	}
	nativeCtx := context.Background()
	if got := exemplarContext(nativeCtx); got != nativeCtx {
		t.Fatal("plain exemplar context changed")
	}
	invalidCore := zhtrace.ContextWithSpanContext(context.Background(), zhtrace.TraceContext{TraceID: "bad"})
	if got := exemplarContext(invalidCore); got != invalidCore {
		t.Fatal("invalid core trace context changed")
	}
	badSpan := spanContextFromTraceContext(zhtrace.TraceContext{
		TraceID: "0123456789abcdef0123456789abcdef",
		SpanID:  "bad",
	})
	if badSpan.IsValid() {
		t.Fatal("invalid span ID produced valid span")
	}
	badTrace := spanContextFromTraceContext(zhtrace.TraceContext{
		TraceID: "bad",
		SpanID:  "0123456789abcdef",
	})
	if badTrace.IsValid() {
		t.Fatal("invalid trace ID produced valid span")
	}
}

func TestGatherInt64DataAndDeltaValidation(t *testing.T) {
	t.Run("int64 sum and gauge conversion", func(t *testing.T) {
		reader := &fakeReader{rm: fakeScopeMetrics("fake-scope",
			metricdata.Metrics{Name: "c", Data: metricdata.Sum[int64]{
				Temporality: metricdata.CumulativeTemporality,
				IsMonotonic: true,
				DataPoints:  []metricdata.DataPoint[int64]{{Value: 5}},
			}},
			metricdata.Metrics{Name: "g", Data: metricdata.Gauge[int64]{
				DataPoints: []metricdata.DataPoint[int64]{{Value: 3}},
			}},
		)}
		reg := newFakeRegistry(t, reader)
		reg.Counter("c")
		reg.Gauge("g")
		families, err := reg.GatherContext(context.Background())
		if err != nil {
			t.Fatalf("GatherContext: %v", err)
		}
		if m := metricForLabels(t, familyByName(t, families, "c"), map[string]string{}); m.Counter != 5 {
			t.Fatalf("counter = %v", m.Counter)
		}
		if m := metricForLabels(t, familyByName(t, families, "g"), map[string]string{}); m.Gauge != 3 {
			t.Fatalf("gauge = %v", m.Gauge)
		}
	})

	t.Run("cumulative int64 and histogram validation", func(t *testing.T) {
		reader := &fakeReader{rm: fakeScopeMetrics("fake-scope",
			metricdata.Metrics{Name: "c", Data: metricdata.Sum[int64]{
				Temporality: metricdata.CumulativeTemporality,
				IsMonotonic: true,
			}},
			metricdata.Metrics{Name: "g", Data: metricdata.Gauge[int64]{}},
			metricdata.Metrics{Name: "h", Data: metricdata.Histogram[float64]{
				Temporality: metricdata.CumulativeTemporality,
			}},
			metricdata.Metrics{Name: "h64", Data: metricdata.Histogram[int64]{
				Temporality: metricdata.CumulativeTemporality,
			}},
		)}
		reg := newFakeRegistry(t, reader)
		reg.Counter("c")
		reg.Gauge("g")
		reg.Histogram("h", []float64{1})
		if _, err := reg.GatherContext(context.Background()); err != nil {
			t.Fatalf("cumulative validation: %v", err)
		}
	})

	deltaCases := []metricdata.Metrics{
		{Name: "c", Data: metricdata.Sum[int64]{Temporality: metricdata.DeltaTemporality}},
		{Name: "c", Data: metricdata.Histogram[float64]{Temporality: metricdata.DeltaTemporality}},
		{Name: "c", Data: metricdata.Histogram[int64]{Temporality: metricdata.DeltaTemporality}},
	}
	for _, m := range deltaCases {
		reader := &fakeReader{rm: fakeScopeMetrics("fake-scope", m)}
		reg := newFakeRegistry(t, reader)
		_, err := reg.GatherContext(context.Background())
		if !errors.Is(err, ErrNonCumulativeReader) {
			t.Errorf("delta %T err = %v", m.Data, err)
		}
	}
}

func TestGatherMergeUnsupportedTypesAndNonMonotonic(t *testing.T) {
	cases := []struct {
		name string
		reg  func(*Registry)
		data metricdata.Aggregation
	}{
		{
			name: "gauge registered receives sum",
			reg:  func(r *Registry) { r.Gauge("m") },
			data: metricdata.Sum[float64]{Temporality: metricdata.CumulativeTemporality, IsMonotonic: true},
		},
		{
			name: "histogram registered receives gauge",
			reg:  func(r *Registry) { r.Histogram("m", []float64{1}) },
			data: metricdata.Gauge[float64]{},
		},
		{
			name: "counter registered receives histogram",
			reg:  func(r *Registry) { r.Counter("m") },
			data: metricdata.Histogram[float64]{Temporality: metricdata.CumulativeTemporality},
		},
		{
			name: "counter non-monotonic int64 sum",
			reg:  func(r *Registry) { r.Counter("m") },
			data: metricdata.Sum[int64]{Temporality: metricdata.CumulativeTemporality, IsMonotonic: false},
		},
		{
			name: "gauge receives int64 sum",
			reg:  func(r *Registry) { r.Gauge("m") },
			data: metricdata.Sum[int64]{Temporality: metricdata.CumulativeTemporality, IsMonotonic: true},
		},
		{
			name: "histogram receives int64 histogram",
			reg:  func(r *Registry) { r.Histogram("m", []float64{1}) },
			data: metricdata.Histogram[int64]{Temporality: metricdata.CumulativeTemporality},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := &fakeReader{rm: fakeScopeMetrics("fake-scope", metricdata.Metrics{Name: "m", Data: tc.data})}
			reg := newFakeRegistry(t, reader)
			tc.reg(reg)
			if _, err := reg.GatherContext(context.Background()); !errors.Is(err, ErrUnsupportedAggregation) {
				t.Fatalf("err = %v", err)
			}
		})
	}

	// A cumulative int64 matching histogram is not representable either.
	reader := &fakeReader{rm: fakeScopeMetrics("fake-scope", metricdata.Metrics{Name: "m", Data: metricdata.Histogram[int64]{
		Temporality: metricdata.CumulativeTemporality,
	}})}
	reg := newFakeRegistry(t, reader)
	reg.Histogram("m", []float64{1})
	if _, err := reg.GatherContext(context.Background()); !errors.Is(err, ErrUnsupportedAggregation) {
		t.Fatalf("int64 histogram err = %v", err)
	}
}

func TestSameBoundsAndBoundsHelpers(t *testing.T) {
	// Direct helper paths for applyCollectedBounds with no histogram data and
	// with matching bounds.
	points := map[string]zhmetrics.Metric{
		"a": {Histogram: &zhmetrics.HistogramValue{Buckets: map[float64]uint64{1: 0}}},
	}
	applyCollectedBounds(points, nil)
	readerMetrics := []metricdata.Metrics{{Name: "h", Data: metricdata.Gauge[float64]{}}}
	applyCollectedBounds(points, readerMetrics)
	histMetrics := []metricdata.Metrics{{Name: "h", Data: metricdata.Histogram[float64]{
		DataPoints: []metricdata.HistogramDataPoint[float64]{{Bounds: []float64{1}}},
	}}}
	applyCollectedBounds(points, histMetrics)
	if _, ok := points["a"].Histogram.Buckets[1]; !ok || len(points["a"].Histogram.Buckets) != 1 {
		t.Fatalf("matching bounds rewritten unexpectedly: %v", points["a"].Histogram.Buckets)
	}
	// Empty points and bounds.
	applyCollectedBounds(map[string]zhmetrics.Metric{}, histMetrics)
}

func TestNewRegistryVersionAndResourceMeter(t *testing.T) {
	reader := &fakeReader{rm: fakeScopeMetrics(defaultInstrumentationName)}
	reg, err := NewRegistry(RegistryConfig{Reader: reader, InstrumentationVersion: "v1.0.0"})
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	if reg == nil {
		t.Fatal("nil registry")
	}
	_ = instrumentation.Scope{}
}
