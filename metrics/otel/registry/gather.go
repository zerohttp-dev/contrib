package registry

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"

	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
)

// GatherContext runs collectors, collects from the configured reader, and
// returns metric families for the metrics registered with this Registry.
func (r *Registry) GatherContext(ctx context.Context) ([]zhmetrics.MetricFamily, error) {
	ctx = normalizeContext(ctx)

	r.collectorsMu.RLock()
	collectors := slices.Clone(r.collectors)
	r.collectorsMu.RUnlock()
	for _, c := range collectors {
		c.Collect()
	}

	if isNilInterface(r.reader) {
		return nil, ErrMissingReader
	}

	r.gatherMu.Lock()
	defer r.gatherMu.Unlock()

	var rm metricdata.ResourceMetrics
	if err := r.reader.Collect(ctx, &rm); err != nil {
		return nil, err
	}
	if err := validateCumulative(&rm); err != nil {
		return nil, err
	}

	r.mu.RLock()
	descriptors := make([]*descriptor, 0, len(r.descriptors))
	byOtelName := make(map[string]*descriptor, len(r.descriptors))
	for _, d := range r.descriptors {
		descriptors = append(descriptors, d)
		byOtelName[strings.ToLower(d.otelName)] = d
	}
	r.mu.RUnlock()

	sort.Slice(descriptors, func(i, j int) bool {
		return descriptors[i].sourceName < descriptors[j].sourceName
	})

	collected := make(map[*descriptor][]metricdata.Metrics, len(descriptors))
	for _, sm := range rm.ScopeMetrics {
		if sm.Scope.Name != r.cfg.InstrumentationName {
			continue
		}
		for _, m := range sm.Metrics {
			d, ok := byOtelName[strings.ToLower(m.Name)]
			if !ok {
				continue
			}
			collected[d] = append(collected[d], m)
		}
	}

	families := make([]zhmetrics.MetricFamily, 0, len(descriptors))
	for _, d := range descriptors {
		if len(collected[d]) == 0 && d.recorded.Load() {
			return families, fmt.Errorf("%w: metric %q produced no data; a view may drop it", ErrUnsupportedAggregation, d.sourceName)
		}
		points := zeroPoints(d)
		for _, m := range collected[d] {
			if err := mergeInto(d, m, points); err != nil {
				return families, err
			}
		}
		if d.kind == kindHistogram {
			applyCollectedBounds(points, collected[d])
		}
		families = append(families, buildFamily(d, points))
	}
	return families, nil
}

// applyCollectedBounds updates synthesized zero histograms when a view changes
// the bucket boundaries reported by the reader.
func applyCollectedBounds(points map[string]zhmetrics.Metric, metrics []metricdata.Metrics) {
	var bounds []float64
	for _, m := range metrics {
		h, ok := m.Data.(metricdata.Histogram[float64])
		if !ok {
			continue
		}
		for _, dp := range h.DataPoints {
			if len(dp.Bounds) > 0 {
				bounds = dp.Bounds
				break
			}
		}
		if len(bounds) > 0 {
			break
		}
	}
	if len(bounds) == 0 {
		return
	}
	for key, p := range points {
		if p.Histogram == nil || p.Histogram.Count != 0 || p.Histogram.Sum != 0 {
			continue
		}
		if sameBounds(p.Histogram.Buckets, bounds) {
			continue
		}
		buckets := make(map[float64]uint64, len(bounds))
		for _, b := range bounds {
			buckets[b] = 0
		}
		p.Histogram.Buckets = buckets
		points[key] = p
	}
}

func sameBounds(buckets map[float64]uint64, bounds []float64) bool {
	if len(buckets) != len(bounds) {
		return false
	}
	for _, b := range bounds {
		if _, ok := buckets[b]; !ok {
			return false
		}
	}
	return true
}

func validateCumulative(rm *metricdata.ResourceMetrics) error {
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Sum[float64]:
				if data.Temporality != metricdata.CumulativeTemporality {
					return fmt.Errorf("%w: metric %q", ErrNonCumulativeReader, m.Name)
				}
			case metricdata.Sum[int64]:
				if data.Temporality != metricdata.CumulativeTemporality {
					return fmt.Errorf("%w: metric %q", ErrNonCumulativeReader, m.Name)
				}
			case metricdata.Histogram[float64]:
				if data.Temporality != metricdata.CumulativeTemporality {
					return fmt.Errorf("%w: metric %q", ErrNonCumulativeReader, m.Name)
				}
			case metricdata.Histogram[int64]:
				if data.Temporality != metricdata.CumulativeTemporality {
					return fmt.Errorf("%w: metric %q", ErrNonCumulativeReader, m.Name)
				}
			}
		}
	}
	return nil
}

func zeroPoints(d *descriptor) map[string]zhmetrics.Metric {
	d.mu.RLock()
	points := make(map[string]zhmetrics.Metric, len(d.series))
	for key, s := range d.series {
		m := zhmetrics.Metric{Labels: cloneLabels(s.labels)}
		switch d.kind {
		case kindCounter:
			m.Counter = 0
		case kindGauge:
			m.Gauge = 0
		case kindHistogram:
			buckets := make(map[float64]uint64, len(d.buckets))
			for _, b := range d.buckets {
				buckets[b] = 0
			}
			m.Histogram = &zhmetrics.HistogramValue{Buckets: buckets}
		}
		points[key] = m
	}
	d.mu.RUnlock()
	return points
}

func cloneLabels(labels map[string]string) map[string]string {
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		out[k] = v
	}
	return out
}

func mergeInto(d *descriptor, m metricdata.Metrics, points map[string]zhmetrics.Metric) error {
	switch d.kind {
	case kindCounter:
		switch data := m.Data.(type) {
		case metricdata.Sum[float64]:
			if !data.IsMonotonic {
				return fmt.Errorf("%w: metric %q has non-monotonic sum", ErrUnsupportedAggregation, d.sourceName)
			}
			for _, dp := range data.DataPoints {
				labels, overflow := labelsFromAttributeSet(dp.Attributes)
				if overflow {
					continue
				}
				key := labelKeyFromLabels(labels)
				points[key] = zhmetrics.Metric{Labels: cloneLabels(labels), Counter: dp.Value}
			}
			return nil
		case metricdata.Sum[int64]:
			if !data.IsMonotonic {
				return fmt.Errorf("%w: metric %q has non-monotonic sum", ErrUnsupportedAggregation, d.sourceName)
			}
			for _, dp := range data.DataPoints {
				labels, overflow := labelsFromAttributeSet(dp.Attributes)
				if overflow {
					continue
				}
				key := labelKeyFromLabels(labels)
				points[key] = zhmetrics.Metric{Labels: cloneLabels(labels), Counter: float64(dp.Value)}
			}
			return nil
		default:
			return fmt.Errorf("%w: metric %q is a counter but collected as %T", ErrUnsupportedAggregation, d.sourceName, m.Data)
		}
	case kindGauge:
		switch data := m.Data.(type) {
		case metricdata.Gauge[float64]:
			for _, dp := range data.DataPoints {
				labels, overflow := labelsFromAttributeSet(dp.Attributes)
				if overflow {
					continue
				}
				key := labelKeyFromLabels(labels)
				points[key] = zhmetrics.Metric{Labels: cloneLabels(labels), Gauge: dp.Value}
			}
			return nil
		case metricdata.Gauge[int64]:
			for _, dp := range data.DataPoints {
				labels, overflow := labelsFromAttributeSet(dp.Attributes)
				if overflow {
					continue
				}
				key := labelKeyFromLabels(labels)
				points[key] = zhmetrics.Metric{Labels: cloneLabels(labels), Gauge: float64(dp.Value)}
			}
			return nil
		default:
			return fmt.Errorf("%w: metric %q is a gauge but collected as %T", ErrUnsupportedAggregation, d.sourceName, m.Data)
		}
	case kindHistogram:
		switch data := m.Data.(type) {
		case metricdata.Histogram[float64]:
			for _, dp := range data.DataPoints {
				labels, overflow := labelsFromAttributeSet(dp.Attributes)
				if overflow {
					continue
				}
				if len(dp.Bounds) == 0 || len(dp.BucketCounts) != len(dp.Bounds)+1 {
					return fmt.Errorf("metrics/otel/registry: metric %q: invalid histogram data: %d bounds, %d bucket counts", d.sourceName, len(dp.Bounds), len(dp.BucketCounts))
				}
				buckets := make(map[float64]uint64, len(dp.Bounds))
				var cumulative uint64
				for i, bound := range dp.Bounds {
					cumulative += dp.BucketCounts[i]
					buckets[bound] = cumulative
				}
				key := labelKeyFromLabels(labels)
				points[key] = zhmetrics.Metric{
					Labels: cloneLabels(labels),
					Histogram: &zhmetrics.HistogramValue{
						Buckets: buckets,
						Sum:     dp.Sum,
						Count:   dp.Count,
					},
				}
			}
			return nil
		default:
			return fmt.Errorf("%w: metric %q is a histogram but collected as %T", ErrUnsupportedAggregation, d.sourceName, m.Data)
		}
	default:
		return fmt.Errorf("%w: metric %q has unknown kind", ErrUnsupportedAggregation, d.sourceName)
	}
}

func buildFamily(d *descriptor, points map[string]zhmetrics.Metric) zhmetrics.MetricFamily {
	metrics := make([]zhmetrics.Metric, 0, len(points))
	for _, p := range points {
		metrics = append(metrics, p)
	}
	return zhmetrics.MetricFamily{
		Name:       d.sourceName,
		Help:       d.help,
		Type:       d.typ,
		LabelNames: slices.Clone(d.labelNames),
		Metrics:    metrics,
	}
}
