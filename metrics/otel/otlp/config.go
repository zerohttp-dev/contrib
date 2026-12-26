package otlp

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
)

var (
	// ErrMissingServiceName is returned when Config.ServiceName is empty and
	// Config.Resource is nil.
	ErrMissingServiceName = errors.New("otlp: service name is required")

	// ErrConflictingTLS is returned when Insecure and TLSConfig are both set.
	ErrConflictingTLS = errors.New("otlp: Insecure and TLSConfig are mutually exclusive")
)

// Config configures an OTLP metric MeterProvider.
type Config struct {
	// ServiceName is the service.name resource attribute. Required unless
	// Resource is set.
	ServiceName string

	// Endpoint is the OTLP endpoint in host:port form. When empty, the
	// exporter default or OTEL_EXPORTER_OTLP_* environment variable is used.
	Endpoint string

	// EndpointURL is the OTLP endpoint as a URL. When set, it takes
	// precedence over Endpoint.
	EndpointURL string

	// Insecure disables TLS. It cannot be combined with TLSConfig.
	Insecure bool

	// TLSConfig configures the client TLS connection. It cannot be combined
	// with Insecure.
	TLSConfig *tls.Config

	// Headers are sent with every export request.
	Headers map[string]string

	// Compression is "gzip", "none", or empty (no explicit compressor).
	Compression string

	// Resource is the metric resource. When set, it takes precedence over
	// ServiceName, ResourceAttributes, and ResourceDetectors.
	Resource *resource.Resource

	// ResourceDetectors add resource attributes from the environment or a
	// cloud provider. ServiceName is always added unless Resource is set.
	ResourceDetectors []resource.Detector

	// ResourceAttributes add attributes to the default resource.
	ResourceAttributes []attribute.KeyValue

	// Interval is the periodic export interval. Zero uses the SDK default.
	Interval time.Duration

	// Timeout is the export timeout. Zero uses the SDK default.
	Timeout time.Duration

	// TemporalitySelector is passed to the OTLP exporter to select metric
	// temporality per instrument kind. When nil, the exporter default applies.
	TemporalitySelector metric.TemporalitySelector

	// CardinalityLimit sets the MeterProvider cardinality limit. nil uses the
	// SDK default; zero disables the limit.
	CardinalityLimit *int

	// GatherReader attaches a cumulative ManualReader for the registry
	// adapter's Gather method. nil means enabled. Set to a pointer to false to
	// disable it for observer-only or extra-reader-only setups.
	GatherReader *bool

	// ExtraReaders are attached to the MeterProvider in addition to the
	// periodic reader and the optional gather reader.
	ExtraReaders []metric.Reader

	// SetGlobalProvider installs the provider as otel.GetMeterProvider().
	SetGlobalProvider bool
}

func (c Config) validate() error {
	if c.ServiceName == "" && c.Resource == nil {
		return ErrMissingServiceName
	}
	if c.Insecure && c.TLSConfig != nil {
		return ErrConflictingTLS
	}
	switch strings.ToLower(c.Compression) {
	case "", "gzip", "none":
	default:
		return fmt.Errorf("otlp: unsupported compression %q (use \"gzip\" or \"none\")", c.Compression)
	}
	return nil
}

func buildResource(ctx context.Context, cfg Config) (*resource.Resource, error) {
	if cfg.Resource != nil {
		return cfg.Resource, nil
	}

	attrs := []attribute.KeyValue{
		semconv.ServiceNameKey.String(cfg.ServiceName),
	}
	attrs = append(attrs, cfg.ResourceAttributes...)

	if len(cfg.ResourceDetectors) == 0 {
		return resource.NewWithAttributes(semconv.SchemaURL, attrs...), nil
	}

	res, err := resource.New(ctx,
		resource.WithAttributes(attrs...),
		resource.WithDetectors(cfg.ResourceDetectors...),
	)
	if err != nil {
		return nil, fmt.Errorf("otlp: create resource: %w", err)
	}
	return res, nil
}

func compressionOption(cfg Config) (string, bool) {
	switch strings.ToLower(cfg.Compression) {
	case "gzip":
		return "gzip", true
	case "none":
		return "none", true
	default:
		return "", false
	}
}

func newProvider(ctx context.Context, cfg Config, exporter metric.Exporter) (*Provider, error) {
	res, err := buildResource(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return newProviderWithResource(cfg, res, exporter), nil
}

func newProviderWithResource(cfg Config, res *resource.Resource, exporter metric.Exporter) *Provider {
	periodicOpts := []metric.PeriodicReaderOption{}
	if cfg.Interval > 0 {
		periodicOpts = append(periodicOpts, metric.WithInterval(cfg.Interval))
	}
	if cfg.Timeout > 0 {
		periodicOpts = append(periodicOpts, metric.WithTimeout(cfg.Timeout))
	}
	periodic := metric.NewPeriodicReader(exporter, periodicOpts...)

	opts := []metric.Option{
		metric.WithReader(periodic),
		metric.WithResource(res),
	}

	var manual *metric.ManualReader
	if cfg.GatherReader == nil || *cfg.GatherReader {
		manual = metric.NewManualReader(metric.WithTemporalitySelector(cumulativeTemporality))
		opts = append(opts, metric.WithReader(manual))
	}
	for _, reader := range cfg.ExtraReaders {
		if reader != nil {
			opts = append(opts, metric.WithReader(reader))
		}
	}
	if cfg.CardinalityLimit != nil {
		opts = append(opts, metric.WithCardinalityLimit(*cfg.CardinalityLimit))
	}

	mp := metric.NewMeterProvider(opts...)
	if cfg.SetGlobalProvider {
		otel.SetMeterProvider(mp)
	}

	return &Provider{MeterProvider: mp, Reader: manual}
}

func cumulativeTemporality(metric.InstrumentKind) metricdata.Temporality {
	return metricdata.CumulativeTemporality
}
