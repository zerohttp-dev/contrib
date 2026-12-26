package registry

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

const (
	defaultInstrumentationName = "go.zerohttp.dev/contrib/metrics/otel/registry"
	defaultMaxCardinality      = 1000
)

var (
	// ErrMissingReader is returned by NewRegistry when RegistryConfig.Reader is nil.
	ErrMissingReader = errors.New("metrics/otel/registry: Reader is required for Gather")
	// ErrNonCumulativeReader is returned by GatherContext when the reader
	// reports delta temporality for a sum or histogram.
	ErrNonCumulativeReader = errors.New("metrics/otel/registry: Reader must report cumulative temporality")
	// ErrInvalidBuckets is returned when histogram buckets are not strictly
	// increasing.
	ErrInvalidBuckets = errors.New("metrics/otel/registry: histogram buckets must be sorted and strictly increasing")
	// ErrUnsupportedAggregation is returned by GatherContext for aggregations
	// that cannot be represented as zerohttp MetricFamily values.
	ErrUnsupportedAggregation = errors.New("metrics/otel/registry: unsupported metric aggregation")
)

// NameUnit is the OpenTelemetry instrument name and unit for a zerohttp metric.
type NameUnit struct {
	Name string
	Unit string
}

// MetricReader is satisfied by *sdkmetric.ManualReader. It must report
// cumulative temporality for counters and histograms.
type MetricReader interface {
	Collect(ctx context.Context, rm *metricdata.ResourceMetrics) error
}

// RegistryConfig configures an OpenTelemetry-backed metrics registry.
type RegistryConfig struct {
	// MeterProvider supplies instruments. nil uses otel.GetMeterProvider().
	MeterProvider metric.MeterProvider

	// InstrumentationName is the instrumentation scope name. Use a distinct
	// name per Registry sharing a MeterProvider. Default:
	// "go.zerohttp.dev/contrib/metrics/otel/registry".
	InstrumentationName    string
	InstrumentationVersion string

	// Reader is required for Gather. Pass Provider.Reader from
	// contrib/metrics/otel/otlp or a cumulative ManualReader attached to your
	// own MeterProvider.
	Reader MetricReader

	// Ignore skips matching zerohttp metric names; their handles are no-ops.
	Ignore []string

	// MapName overrides the OTel instrument name and unit for a zerohttp name.
	// When nil, valid names are kept, invalid characters are sanitized
	// deterministically, units are inferred from "_seconds" (s) and "_bytes"
	// (By), and "_total" is not stripped. Set MapName when exporting through
	// OpenTelemetry's Prometheus exporter if a counter name such as
	// "orders_total" could collide with a gauge named "orders"; OTel metric
	// names are lowercased and Prometheus naming conventions may otherwise
	// reject or conflate instruments with the same base name.
	MapName func(name string) (otelName, unit string)

	// MaxCardinality limits unique label combinations per metric.
	// nil uses 1000, matching core. Set to 0 for unlimited.
	MaxCardinality *int
}
