package registry

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
)

// Registry implements zerohttp's metrics.Registry over an OpenTelemetry meter.
type Registry struct {
	cfg      RegistryConfig
	meter    metric.Meter
	reader   MetricReader
	maxCard  int
	ignore   map[string]struct{}
	gatherMu sync.Mutex

	mu          sync.RWMutex
	descriptors map[string]*descriptor
	otelNames   map[string]*descriptor

	collectorsMu sync.RWMutex
	collectors   []zhmetrics.Collector
}

var (
	_ zhmetrics.Registry        = (*Registry)(nil)
	_ zhmetrics.ContextGatherer = (*Registry)(nil)
)

// NewRegistry creates an OpenTelemetry-backed metrics registry.
func NewRegistry(cfg RegistryConfig) (*Registry, error) {
	if isNilInterface(cfg.Reader) {
		return nil, ErrMissingReader
	}
	if cfg.InstrumentationName == "" {
		cfg.InstrumentationName = defaultInstrumentationName
	}
	mp := cfg.MeterProvider
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	var meterOpts []metric.MeterOption
	if cfg.InstrumentationVersion != "" {
		meterOpts = append(meterOpts, metric.WithInstrumentationVersion(cfg.InstrumentationVersion))
	}
	maxCard := defaultMaxCardinality
	if cfg.MaxCardinality != nil {
		maxCard = *cfg.MaxCardinality
	}
	ignore := make(map[string]struct{}, len(cfg.Ignore))
	for _, name := range cfg.Ignore {
		ignore[name] = struct{}{}
	}
	return &Registry{
		cfg:         cfg,
		meter:       mp.Meter(cfg.InstrumentationName, meterOpts...),
		reader:      cfg.Reader,
		maxCard:     maxCard,
		ignore:      ignore,
		descriptors: make(map[string]*descriptor),
		otelNames:   make(map[string]*descriptor),
	}, nil
}

type descriptor struct {
	sourceName     string
	otelName       string
	help           string
	kind           metricKind
	typ            zhmetrics.MetricType
	labelNames     []string
	buckets        []float64
	maxCardinality int

	counter   metric.Float64Counter
	gauge     metric.Float64Gauge
	histogram metric.Float64Histogram

	mu       sync.RWMutex
	series   map[string]*series
	recorded atomic.Bool
}

type series struct {
	labels     map[string]string
	key        string
	attrs      attribute.Set
	gaugeMu    sync.Mutex
	gaugeValue float64
	handle     any
}

func (r *Registry) ignored(name string) bool {
	_, ok := r.ignore[name]
	return ok
}

func (r *Registry) Counter(name string, labels ...string) zhmetrics.Counter {
	if r.ignored(name) {
		return noopCounter{}
	}
	d, err := r.ensure(name, "", labels, nil, kindCounter, false)
	if err != nil {
		panic(err)
	}
	return &counterVecHandle{desc: d}
}

func (r *Registry) RegisterCounter(name, help string, labels ...string) (zhmetrics.Counter, error) {
	if r.ignored(name) {
		return noopCounter{}, nil
	}
	d, err := r.ensure(name, help, labels, nil, kindCounter, true)
	if err != nil {
		return noopCounter{}, err
	}
	return &counterVecHandle{desc: d}, nil
}

func (r *Registry) Gauge(name string, labels ...string) zhmetrics.Gauge {
	if r.ignored(name) {
		return noopGauge{}
	}
	d, err := r.ensure(name, "", labels, nil, kindGauge, false)
	if err != nil {
		panic(err)
	}
	return &gaugeVecHandle{desc: d}
}

func (r *Registry) RegisterGauge(name, help string, labels ...string) (zhmetrics.Gauge, error) {
	if r.ignored(name) {
		return noopGauge{}, nil
	}
	d, err := r.ensure(name, help, labels, nil, kindGauge, true)
	if err != nil {
		return noopGauge{}, err
	}
	return &gaugeVecHandle{desc: d}, nil
}

func (r *Registry) Histogram(name string, buckets []float64, labels ...string) zhmetrics.Histogram {
	if r.ignored(name) {
		return noopHistogram{}
	}
	d, err := r.ensure(name, "", labels, buckets, kindHistogram, false)
	if err != nil {
		panic(err)
	}
	return &histogramVecHandle{desc: d}
}

func (r *Registry) RegisterHistogram(name, help string, buckets []float64, labels ...string) (zhmetrics.Histogram, error) {
	if r.ignored(name) {
		return noopHistogram{}, nil
	}
	d, err := r.ensure(name, help, labels, buckets, kindHistogram, true)
	if err != nil {
		return noopHistogram{}, err
	}
	return &histogramVecHandle{desc: d}, nil
}

func (r *Registry) ensure(name, help string, labels []string, buckets []float64, kind metricKind, strict bool) (*descriptor, error) {
	if kind == kindHistogram {
		normalized, err := normalizeBuckets(buckets)
		if err != nil {
			return nil, err
		}
		buckets = normalized
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if d, ok := r.descriptors[name]; ok {
		if d.kind != kind {
			return nil, fmt.Errorf("%w: %q is a %s", zhmetrics.ErrMetricTypeConflict, name, d.typ.String())
		}
		if !slices.Equal(d.labelNames, labels) {
			return nil, fmt.Errorf("%w: %q has labels %v, got %v", zhmetrics.ErrLabelMismatch, name, d.labelNames, labels)
		}
		if kind == kindHistogram && !slices.Equal(d.buckets, buckets) {
			return nil, fmt.Errorf("%w: %q has buckets %v, got %v", zhmetrics.ErrBucketMismatch, name, d.buckets, buckets)
		}
		if strict {
			return nil, fmt.Errorf("%w: %q", zhmetrics.ErrDuplicateMetric, name)
		}
		return d, nil
	}

	var otelName, unit string
	if r.cfg.MapName != nil {
		otelName, unit = r.cfg.MapName(name)
		if !isValidOtelName(otelName) {
			return nil, fmt.Errorf("metrics/otel/registry: MapName returned invalid OTel metric name %q for %q", otelName, name)
		}
	} else {
		otelName, unit = defaultMapName(name)
	}
	claimKey := strings.ToLower(otelName)
	if other, ok := r.otelNames[claimKey]; ok {
		return nil, fmt.Errorf("%w: %q maps to OTel name %q already used by %q", zhmetrics.ErrDuplicateMetric, name, otelName, other.sourceName)
	}

	helpPrefix := "Total "
	typ := zhmetrics.CounterType
	switch kind {
	case kindGauge:
		helpPrefix = "Current "
		typ = zhmetrics.GaugeType
	case kindHistogram:
		helpPrefix = "Distribution of "
		typ = zhmetrics.HistogramType
	}
	description := helpOr(help, helpPrefix, name)

	d := &descriptor{
		sourceName:     name,
		otelName:       otelName,
		help:           description,
		kind:           kind,
		typ:            typ,
		labelNames:     slices.Clone(labels),
		buckets:        slices.Clone(buckets),
		maxCardinality: r.maxCard,
		series:         make(map[string]*series),
	}

	var err error
	switch kind {
	case kindCounter:
		opts := []metric.Float64CounterOption{metric.WithDescription(description)}
		if unit != "" {
			opts = append(opts, metric.WithUnit(unit))
		}
		d.counter, err = r.meter.Float64Counter(otelName, opts...)
	case kindGauge:
		opts := []metric.Float64GaugeOption{metric.WithDescription(description)}
		if unit != "" {
			opts = append(opts, metric.WithUnit(unit))
		}
		d.gauge, err = r.meter.Float64Gauge(otelName, opts...)
	case kindHistogram:
		opts := []metric.Float64HistogramOption{
			metric.WithDescription(description),
			metric.WithExplicitBucketBoundaries(buckets...),
		}
		if unit != "" {
			opts = append(opts, metric.WithUnit(unit))
		}
		d.histogram, err = r.meter.Float64Histogram(otelName, opts...)
	}
	if err != nil {
		return nil, fmt.Errorf("metrics/otel/registry: create instrument %q for %q: %w", otelName, name, err)
	}

	r.descriptors[name] = d
	r.otelNames[claimKey] = d
	return d, nil
}

func (d *descriptor) getSeries(values []string) *series {
	labels := labelsFromValues(d.labelNames, values)
	key := labelKeyFromLabels(labels)

	d.mu.RLock()
	s := d.series[key]
	d.mu.RUnlock()
	if s != nil {
		return s
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if s := d.series[key]; s != nil {
		return s
	}
	if d.maxCardinality > 0 && len(d.series) >= d.maxCardinality {
		return nil
	}
	s = &series{
		labels: labels,
		key:    key,
		attrs:  attrsFromLabels(labels),
	}
	switch d.kind {
	case kindCounter:
		s.handle = &counterHandle{desc: d, series: s}
	case kindGauge:
		s.handle = &gaugeHandle{desc: d, series: s}
	case kindHistogram:
		s.handle = &histogramHandle{desc: d, series: s}
	}
	d.series[key] = s
	return s
}

func (d *descriptor) getCounter(values []string) zhmetrics.Counter {
	s := d.getSeries(values)
	if s == nil {
		return noopCounter{}
	}
	return s.handle.(*counterHandle)
}

func (d *descriptor) getGauge(values []string) zhmetrics.Gauge {
	s := d.getSeries(values)
	if s == nil {
		return noopGauge{}
	}
	return s.handle.(*gaugeHandle)
}

func (d *descriptor) getHistogram(values []string) zhmetrics.Histogram {
	s := d.getSeries(values)
	if s == nil {
		return noopHistogram{}
	}
	return s.handle.(*histogramHandle)
}

func (r *Registry) RegisterCollector(collector zhmetrics.Collector) {
	if isNilCollector(collector) {
		panic("metrics/otel/registry: collector must not be nil")
	}
	r.collectorsMu.Lock()
	r.collectors = append(r.collectors, collector)
	r.collectorsMu.Unlock()
}

func (r *Registry) UnregisterCollector(collector zhmetrics.Collector) {
	r.collectorsMu.Lock()
	defer r.collectorsMu.Unlock()
	for i, c := range r.collectors {
		if sameCollector(c, collector) {
			r.collectors = append(r.collectors[:i], r.collectors[i+1:]...)
			return
		}
	}
}

func isNilInterface(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

func isNilCollector(collector zhmetrics.Collector) bool {
	return isNilInterface(collector)
}

func sameCollector(a, b zhmetrics.Collector) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	if ta != tb {
		return false
	}
	if ta.Comparable() {
		return a == b
	}
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	if va.Kind() == reflect.Pointer && vb.Kind() == reflect.Pointer {
		return va.Pointer() == vb.Pointer()
	}
	return false
}

// Gather returns all metric families for exposition. On collection error it
// returns the families collected so far; use GatherContext for the error.
func (r *Registry) Gather() []zhmetrics.MetricFamily {
	families, _ := r.GatherContext(context.Background())
	return families
}
