package registry

import (
	"bytes"
	"context"
	"errors"
	"math"
	"sync"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	otelTrace "go.opentelemetry.io/otel/trace"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
	zhtrace "go.zerohttp.dev/zerohttp/v2/trace"
)

func newTestRegistry(t *testing.T, cfg RegistryConfig, providerOpts ...sdkmetric.Option) (*Registry, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	opts := append([]sdkmetric.Option{sdkmetric.WithReader(reader)}, providerOpts...)
	mp := sdkmetric.NewMeterProvider(opts...)
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	cfg.MeterProvider = mp
	cfg.Reader = reader
	reg, err := NewRegistry(cfg)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	return reg, reader
}

func collectRaw(t *testing.T, reader *sdkmetric.ManualReader) metricdata.ResourceMetrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	return rm
}

func rawMetric(t *testing.T, rm metricdata.ResourceMetrics, name string) metricdata.Metrics {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				return m
			}
		}
	}
	t.Fatalf("metric %q not collected; metrics: %v", name, metricsNames(rm))
	return metricdata.Metrics{}
}

func metricsNames(rm metricdata.ResourceMetrics) []string {
	var out []string
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			out = append(out, m.Name)
		}
	}
	return out
}

func familyByName(t *testing.T, families []zhmetrics.MetricFamily, name string) zhmetrics.MetricFamily {
	t.Helper()
	for _, f := range families {
		if f.Name == name {
			return f
		}
	}
	t.Fatalf("family %q not found in %v", name, familyNames(families))
	return zhmetrics.MetricFamily{}
}

func familyNames(families []zhmetrics.MetricFamily) []string {
	var out []string
	for _, f := range families {
		out = append(out, f.Name)
	}
	return out
}

func metricForLabels(t *testing.T, family zhmetrics.MetricFamily, want map[string]string) zhmetrics.Metric {
	t.Helper()
	for _, m := range family.Metrics {
		match := len(m.Labels) == len(want)
		for k, v := range want {
			if m.Labels[k] != v {
				match = false
				break
			}
		}
		if match {
			return m
		}
	}
	t.Fatalf("metric with labels %v not found in %+v", want, family.Metrics)
	return zhmetrics.Metric{}
}

func TestNewRegistryValidation(t *testing.T) {
	if _, err := NewRegistry(RegistryConfig{}); !errors.Is(err, ErrMissingReader) {
		t.Fatalf("nil reader err = %v", err)
	}
	var typedNil *sdkmetric.ManualReader
	if _, err := NewRegistry(RegistryConfig{Reader: typedNil}); !errors.Is(err, ErrMissingReader) {
		t.Fatalf("typed nil reader err = %v", err)
	}
	reader := sdkmetric.NewManualReader()
	reg, err := NewRegistry(RegistryConfig{Reader: reader})
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	if reg == nil {
		t.Fatal("nil registry")
	}
}

func TestRegistryNamesAndUnits(t *testing.T) {
	reg, reader := newTestRegistry(t, RegistryConfig{})

	reg.Counter("orders_total", "tenant").WithLabelValues("acme").Inc()
	reg.Counter("payload_bytes").Add(10)
	reg.Counter("http:requests").Inc()
	reg.Counter("_private").Inc()
	reg.Histogram("latency_seconds", []float64{0.1, 0.5}).Observe(0.2)

	families := reg.Gather()
	for _, name := range []string{"orders_total", "payload_bytes", "http:requests", "_private", "latency_seconds"} {
		familyByName(t, families, name)
	}

	rm := collectRaw(t, reader)
	if got := rawMetric(t, rm, "orders_total").Unit; got != "" {
		t.Fatalf("orders_total unit = %q", got)
	}
	if got := rawMetric(t, rm, "payload_bytes").Unit; got != "By" {
		t.Fatalf("payload_bytes unit = %q", got)
	}
	if got := rawMetric(t, rm, "latency_seconds").Unit; got != "s" {
		t.Fatalf("latency_seconds unit = %q", got)
	}
	rawMetric(t, rm, "http_requests")
	rawMetric(t, rm, "x__private")
	if _, ok := findRawMetric(rm, "orders"); ok {
		t.Fatal("counter _total must not be stripped")
	}
}

func findRawMetric(rm metricdata.ResourceMetrics, name string) (metricdata.Metrics, bool) {
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				return m, true
			}
		}
	}
	return metricdata.Metrics{}, false
}

func TestRegistryMapName(t *testing.T) {
	reg, reader := newTestRegistry(t, RegistryConfig{
		MapName: func(name string) (string, string) {
			switch name {
			case "orders_total":
				return "shop.orders.total", "1"
			default:
				return "x_" + name, "custom"
			}
		},
	})
	reg.Counter("orders_total").Inc()
	reg.Counter("things").Inc()
	rm := collectRaw(t, reader)
	m := rawMetric(t, rm, "shop.orders.total")
	if m.Unit != "1" {
		t.Fatalf("unit = %q", m.Unit)
	}
	if rawMetric(t, rm, "x_things").Unit != "custom" {
		t.Fatalf("x_things unit missing")
	}
	families := reg.Gather()
	familyByName(t, families, "orders_total")
	familyByName(t, families, "things")
}

func TestRegistryMapNameInvalidReturnsError(t *testing.T) {
	reg, _ := newTestRegistry(t, RegistryConfig{
		MapName: func(string) (string, string) { return "1bad name", "" },
	})
	if _, err := reg.RegisterCounter("c", "help"); err == nil {
		t.Fatal("expected MapName validation error")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("lenient Counter should panic")
		}
	}()
	reg.Counter("c")
}

func TestRegistryIgnore(t *testing.T) {
	reg, _ := newTestRegistry(t, RegistryConfig{Ignore: []string{"ignored_counter", "ignored_hist", "ignored_gauge"}})
	reg.Counter("ignored_counter", "l").WithLabelValues("a").Inc()
	reg.Histogram("ignored_hist", []float64{1}).Observe(1)
	reg.Gauge("ignored_gauge").Set(1)
	if _, err := reg.RegisterCounter("ignored_counter", "h", "l"); err != nil {
		t.Fatalf("RegisterCounter ignored: %v", err)
	}
	families := reg.Gather()
	if len(families) != 0 {
		t.Fatalf("ignored metrics gathered: %v", familyNames(families))
	}
}

func TestRegistryCaseInsensitiveCollision(t *testing.T) {
	reg, _ := newTestRegistry(t, RegistryConfig{})
	reg.Counter("orders_total")
	_, err := reg.RegisterCounter("Orders_Total", "")
	if !errors.Is(err, zhmetrics.ErrDuplicateMetric) {
		t.Fatalf("case collision err = %v", err)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	reg.Counter("Orders_Total")
}

func TestRegistrySanitizationCollision(t *testing.T) {
	reg, _ := newTestRegistry(t, RegistryConfig{})
	reg.Counter("http:requests")
	_, err := reg.RegisterCounter("http_requests", "")
	if !errors.Is(err, zhmetrics.ErrDuplicateMetric) {
		t.Fatalf("sanitization collision err = %v", err)
	}
}

func TestRegistryRegistrationConflicts(t *testing.T) {
	reg, _ := newTestRegistry(t, RegistryConfig{})
	reg.Counter("c", "a", "b")
	if _, err := reg.RegisterCounter("c", "help", "a", "b"); !errors.Is(err, zhmetrics.ErrDuplicateMetric) {
		t.Fatalf("duplicate err = %v", err)
	}
	if _, err := reg.RegisterGauge("c", "help", "a", "b"); !errors.Is(err, zhmetrics.ErrMetricTypeConflict) {
		t.Fatalf("type conflict err = %v", err)
	}
	if _, err := reg.RegisterCounter("c", "help", "a"); !errors.Is(err, zhmetrics.ErrLabelMismatch) {
		t.Fatalf("label mismatch err = %v", err)
	}
	reg.Histogram("h", []float64{0.1, 1})
	if _, err := reg.RegisterHistogram("h", "help", []float64{0.2, 1}); !errors.Is(err, zhmetrics.ErrBucketMismatch) {
		t.Fatalf("bucket mismatch err = %v", err)
	}
	if _, err := reg.RegisterHistogram("h", "help", []float64{1, 0.1}); !errors.Is(err, ErrInvalidBuckets) {
		t.Fatalf("invalid buckets err = %v", err)
	}

	// Lenient variants panic with the same wrapped errors.
	for name, fn := range map[string]func(){
		"type":  func() { reg.Gauge("c", "a", "b") },
		"label": func() { reg.Counter("c", "a") },
		"buck":  func() { reg.Histogram("h", []float64{1, 2}) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("expected panic")
				}
			}()
			fn()
		})
	}

	// Lenient duplicate returns existing and records.
	h, err := reg.RegisterHistogram("h2", "help", []float64{1})
	if err != nil {
		t.Fatalf("RegisterHistogram h2: %v", err)
	}
	h.Observe(0.5)
	again := reg.Histogram("h2", []float64{1})
	again.Observe(0.5)
	f := familyByName(t, reg.Gather(), "h2")
	m := metricForLabels(t, f, map[string]string{})
	if m.Histogram == nil || m.Histogram.Count != 2 {
		t.Fatalf("duplicate lenient handle did not reuse series: %+v", m.Histogram)
	}
}

func TestRegistryBucketValidation(t *testing.T) {
	reg, _ := newTestRegistry(t, RegistryConfig{})
	bad := [][]float64{
		{0.5, 0.1},
		{0.1, 0.1},
		{math.NaN(), 0.2},
		{0.1, math.Inf(1)},
	}
	for _, buckets := range bad {
		if _, err := reg.RegisterHistogram("bad_"+t.Name(), "h", buckets); !errors.Is(err, ErrInvalidBuckets) {
			t.Fatalf("buckets %v err = %v", buckets, err)
		}
	}
	// nil buckets use core defaults.
	reg.Histogram("default_hist", nil).Observe(0.02)
	f := familyByName(t, reg.Gather(), "default_hist")
	m := metricForLabels(t, f, map[string]string{})
	if m.Histogram == nil || len(m.Histogram.Buckets) != len(defaultBuckets) {
		t.Fatalf("default buckets = %+v", m.Histogram)
	}
}

func TestRegistryValueFiltering(t *testing.T) {
	reg, _ := newTestRegistry(t, RegistryConfig{})
	c := reg.Counter("c")
	c.Add(-1)
	c.Add(0)
	c.Add(math.NaN())
	c.Add(math.Inf(1))
	c.Add(math.Inf(-1))
	c.Add(2.5)
	c.Inc()

	g := reg.Gauge("g")
	g.Set(5)
	g.Set(math.NaN())
	g.Set(math.Inf(1))
	g.Add(math.NaN())
	g.Add(math.Inf(-1))
	g.Sub(math.Inf(1))
	g.Add(2)
	g.Sub(1)

	h := reg.Histogram("h", []float64{1, 5})
	h.Observe(-1)
	h.Observe(math.NaN())
	h.Observe(math.Inf(1))
	h.Observe(math.Inf(-1))
	h.Observe(2)

	families := reg.Gather()
	cm := metricForLabels(t, familyByName(t, families, "c"), map[string]string{})
	if cm.Counter != 3.5 {
		t.Fatalf("counter = %v, want 3.5", cm.Counter)
	}
	gm := metricForLabels(t, familyByName(t, families, "g"), map[string]string{})
	if gm.Gauge != 6 {
		t.Fatalf("gauge = %v, want 6", gm.Gauge)
	}
	hm := metricForLabels(t, familyByName(t, families, "h"), map[string]string{})
	if hm.Histogram == nil || hm.Histogram.Count != 1 || hm.Histogram.Sum != 2 {
		t.Fatalf("histogram = %+v", hm.Histogram)
	}
	if hm.Histogram.Buckets[1] != 0 || hm.Histogram.Buckets[5] != 1 {
		t.Fatalf("histogram buckets = %v", hm.Histogram.Buckets)
	}
}

func TestRegistrySeenSeriesZeroSynthesis(t *testing.T) {
	reg, _ := newTestRegistry(t, RegistryConfig{})
	c := reg.Counter("c", "l")
	c.WithLabelValues("a")
	reg.Gauge("g", "l").WithLabelValues("seen")
	reg.Histogram("h", []float64{0.5, 1}, "l").WithLabelValues("seen")
	reg.Counter("empty")

	families := reg.Gather()
	cm := metricForLabels(t, familyByName(t, families, "c"), map[string]string{"l": "a"})
	if cm.Counter != 0 {
		t.Fatalf("counter zero = %v", cm.Counter)
	}
	gm := metricForLabels(t, familyByName(t, families, "g"), map[string]string{"l": "seen"})
	if gm.Gauge != 0 {
		t.Fatalf("gauge zero = %v", gm.Gauge)
	}
	hm := metricForLabels(t, familyByName(t, families, "h"), map[string]string{"l": "seen"})
	if hm.Histogram == nil || hm.Histogram.Count != 0 || hm.Histogram.Sum != 0 || len(hm.Histogram.Buckets) != 2 {
		t.Fatalf("histogram zero = %+v", hm.Histogram)
	}
	for bound, count := range hm.Histogram.Buckets {
		if count != 0 {
			t.Fatalf("bucket %v count = %d", bound, count)
		}
	}
	if empty := familyByName(t, families, "empty"); len(empty.Metrics) != 0 {
		t.Fatalf("empty family metrics = %+v", empty.Metrics)
	}
}

func TestRegistryGaugeConcurrentUpdates(t *testing.T) {
	reg, _ := newTestRegistry(t, RegistryConfig{})
	g := reg.Gauge("g")
	const workers = 100
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			g.Add(1)
		}()
	}
	wg.Wait()
	m := metricForLabels(t, familyByName(t, reg.Gather(), "g"), map[string]string{})
	if m.Gauge != workers {
		t.Fatalf("gauge = %v, want %d", m.Gauge, workers)
	}
}

func TestRegistryCardinalityLimit(t *testing.T) {
	limit := 2
	reg, _ := newTestRegistry(t, RegistryConfig{MaxCardinality: &limit})
	c := reg.Counter("c", "l")
	c.WithLabelValues("a").Inc()
	c.WithLabelValues("b").Inc()
	c.WithLabelValues("c").Inc()
	c.WithLabelValues("a").Inc()

	f := familyByName(t, reg.Gather(), "c")
	if len(f.Metrics) != 2 {
		t.Fatalf("metrics = %+v", f.Metrics)
	}
	if m := metricForLabels(t, f, map[string]string{"l": "a"}); m.Counter != 2 {
		t.Fatalf("a = %v", m.Counter)
	}
	if m := metricForLabels(t, f, map[string]string{"l": "b"}); m.Counter != 1 {
		t.Fatalf("b = %v", m.Counter)
	}

	unlimited := 0
	reg2, _ := newTestRegistry(t, RegistryConfig{MaxCardinality: &unlimited})
	c2 := reg2.Counter("c", "l")
	c2.WithLabelValues("a")
	c2.WithLabelValues("b")
	c2.WithLabelValues("c")
	if got := len(familyByName(t, reg2.Gather(), "c").Metrics); got != 3 {
		t.Fatalf("unlimited series = %d", got)
	}
}

func TestRegistryContextInterfacesAndExemplarFallback(t *testing.T) {
	reg, reader := newTestRegistry(t, RegistryConfig{})
	traceID, _ := otelTrace.TraceIDFromHex("0123456789abcdef0123456789abcdef")
	spanID, _ := otelTrace.SpanIDFromHex("0123456789abcdef")
	sc := otelTrace.NewSpanContext(otelTrace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: otelTrace.FlagsSampled,
	})
	ctx := otelTrace.ContextWithSpanContext(context.Background(), sc)
	cc, ok := reg.Counter("c").(zhmetrics.ContextCounter)
	if !ok {
		t.Fatal("counter does not implement ContextCounter")
	}
	cc.IncContext(ctx)
	h, _ := reg.RegisterHistogram("h", "help", []float64{0.5, 1})
	ch, ok := h.(zhmetrics.ContextHistogram)
	if !ok {
		t.Fatal("histogram does not implement ContextHistogram")
	}
	ch.ObserveContext(ctx, 0.25)

	rm := collectRaw(t, reader)
	cm := rawMetric(t, rm, "c").Data.(metricdata.Sum[float64])
	if len(cm.DataPoints) == 0 || len(cm.DataPoints[0].Exemplars) == 0 {
		t.Fatalf("counter exemplars missing: %+v", cm.DataPoints)
	}
	ex := cm.DataPoints[0].Exemplars[0]
	if !bytes.Equal(ex.TraceID, traceID[:]) || !bytes.Equal(ex.SpanID, spanID[:]) {
		t.Fatalf("counter exemplar trace=%x span=%x", ex.TraceID, ex.SpanID)
	}
	hm := rawMetric(t, rm, "h").Data.(metricdata.Histogram[float64])
	if len(hm.DataPoints) == 0 || len(hm.DataPoints[0].Exemplars) == 0 {
		t.Fatalf("histogram exemplars missing: %+v", hm.DataPoints)
	}
	hex := hm.DataPoints[0].Exemplars[0]
	if !bytes.Equal(hex.TraceID, traceID[:]) || !bytes.Equal(hex.SpanID, spanID[:]) {
		t.Fatalf("histogram exemplar trace=%x span=%x", hex.TraceID, hex.SpanID)
	}

	// zerohttp TraceContext fallback conversion.
	tc := zhtrace.TraceContext{
		TraceID: "11111111111111111111111111111111",
		SpanID:  "2222222222222222",
		Flags:   1,
	}
	fallback := zhtrace.ContextWithSpanContext(context.Background(), tc)
	zhmetrics.CounterInc(fallback, reg.Counter("fallback"))
	rm = collectRaw(t, reader)
	fm := rawMetric(t, rm, "fallback").Data.(metricdata.Sum[float64])
	if len(fm.DataPoints) == 0 || len(fm.DataPoints[0].Exemplars) == 0 {
		t.Fatalf("fallback exemplar missing: %+v", fm.DataPoints)
	}
	wantTrace, _ := otelTrace.TraceIDFromHex(tc.TraceID)
	wantSpan, _ := otelTrace.SpanIDFromHex(tc.SpanID)
	if !bytes.Equal(fm.DataPoints[0].Exemplars[0].TraceID, wantTrace[:]) ||
		!bytes.Equal(fm.DataPoints[0].Exemplars[0].SpanID, wantSpan[:]) {
		t.Fatalf("fallback exemplar = %+v", fm.DataPoints[0].Exemplars[0])
	}

	bound := zhmetrics.BindContext(fallback, reg)
	bound.Counter("bound").Inc()
	rm = collectRaw(t, reader)
	bm := rawMetric(t, rm, "bound").Data.(metricdata.Sum[float64])
	if len(bm.DataPoints) == 0 || len(bm.DataPoints[0].Exemplars) == 0 {
		t.Fatalf("bound exemplar missing: %+v", bm.DataPoints)
	}
	if !bytes.Equal(bm.DataPoints[0].Exemplars[0].TraceID, wantTrace[:]) {
		t.Fatalf("bound exemplar trace = %x", bm.DataPoints[0].Exemplars[0].TraceID)
	}
	_ = reader
}

func TestRegistryCollectors(t *testing.T) {
	reg, _ := newTestRegistry(t, RegistryConfig{})
	for name, fn := range map[string]func(){
		"nil":   func() { reg.RegisterCollector(nil) },
		"typed": func() { var c *countingCollector; reg.RegisterCollector(c) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("expected panic")
				}
			}()
			fn()
		})
	}
	c1 := &countingCollector{}
	c2 := &countingCollector{}
	reg.RegisterCollector(c1)
	reg.RegisterCollector(c2)
	reg.UnregisterCollector(c1)
	reg.Gather()
	if c1.calls != 0 {
		t.Fatalf("unregistered collector called %d times", c1.calls)
	}
	if c2.calls != 1 {
		t.Fatalf("registered collector calls = %d", c2.calls)
	}
	// Uncomparable collectors must not panic.
	reg.RegisterCollector(sliceCollector{1, 2})
	reg.UnregisterCollector(sliceCollector{1, 2})
	reg.Gather()
}

type countingCollector struct{ calls int }

func (c *countingCollector) Collect() { c.calls++ }

type sliceCollector []int

func (sliceCollector) Collect() {}

func TestRegistryScopeIsolation(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	regA, err := NewRegistry(RegistryConfig{MeterProvider: mp, Reader: reader, InstrumentationName: "scope-a"})
	if err != nil {
		t.Fatalf("NewRegistry a: %v", err)
	}
	regB, err := NewRegistry(RegistryConfig{MeterProvider: mp, Reader: reader, InstrumentationName: "scope-b"})
	if err != nil {
		t.Fatalf("NewRegistry b: %v", err)
	}
	regA.Counter("requests").Add(3)
	regB.Counter("requests").Add(7)

	fa := familyByName(t, regA.Gather(), "requests")
	if len(fa.Metrics) != 1 || fa.Metrics[0].Counter != 3 {
		t.Fatalf("scope-a metrics = %+v", fa.Metrics)
	}
	fb := familyByName(t, regB.Gather(), "requests")
	if len(fb.Metrics) != 1 || fb.Metrics[0].Counter != 7 {
		t.Fatalf("scope-b metrics = %+v", fb.Metrics)
	}
	rm := collectRaw(t, reader)
	scopes := make(map[string]bool)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "requests" {
				scopes[sm.Scope.Name] = true
			}
		}
	}
	if !scopes["scope-a"] || !scopes["scope-b"] {
		t.Fatalf("scopes = %v", scopes)
	}
}
