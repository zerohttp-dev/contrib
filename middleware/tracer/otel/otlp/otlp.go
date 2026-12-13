package otlp

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"google.golang.org/grpc/credentials"

	oteltracer "go.zerohttp.dev/contrib/middleware/tracer/otel/v2"
)

var (
	// ErrMissingServiceName is returned when Config.ServiceName is empty.
	ErrMissingServiceName = errors.New("otlp: service name is required")

	// ErrConflictingTLS is returned when Insecure and TLSConfig are both set.
	ErrConflictingTLS = errors.New("otlp: Insecure and TLSConfig are mutually exclusive")
)

// Config configures an OTLP trace provider.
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

	// Sampler configures sampling. When nil, the SDK default is used, which
	// samples every root span. Set sdktrace.ParentBased(sdktrace.TraceIDRatioBased(0.1))
	// to sample ten percent of root spans.
	Sampler sdktrace.Sampler

	// Resource is the trace resource. When set, it takes precedence over
	// ServiceName, ResourceAttributes, and ResourceDetectors.
	Resource *resource.Resource

	// ResourceDetectors add resource attributes from the environment or a
	// cloud provider. ServiceName is always added.
	ResourceDetectors []resource.Detector

	// ResourceAttributes add attributes to the default resource.
	ResourceAttributes []attribute.KeyValue

	// BatchTimeout is the maximum delay before a batch is exported.
	// Zero uses the SDK default.
	BatchTimeout time.Duration

	// MaxQueueSize is the maximum number of spans queued for export.
	// Zero uses the SDK default.
	MaxQueueSize int

	// MaxExportBatchSize is the maximum number of spans per export.
	// Zero uses the SDK default.
	MaxExportBatchSize int

	// SetGlobalProvider installs the provider as otel.GetTracerProvider().
	// It defaults to false so the adapter does not override application
	// instrumentation. When true, the caller is responsible for restoring the
	// previous provider if needed.
	SetGlobalProvider bool
}

// NewHTTP creates a Tracer backed by an OTLP HTTP exporter.
// The returned shutdown function flushes and stops the provider. Pass a
// bounded context to it during application shutdown.
func NewHTTP(ctx context.Context, cfg Config) (*oteltracer.Tracer, func(context.Context) error, error) {
	if err := cfg.validate(); err != nil {
		return nil, nil, err
	}

	opts := []otlptracehttp.Option{}
	if cfg.EndpointURL != "" {
		opts = append(opts, otlptracehttp.WithEndpointURL(cfg.EndpointURL))
	} else if cfg.Endpoint != "" {
		opts = append(opts, otlptracehttp.WithEndpoint(cfg.Endpoint))
	}
	if cfg.Insecure {
		opts = append(opts, otlptracehttp.WithInsecure())
	}
	if cfg.TLSConfig != nil {
		opts = append(opts, otlptracehttp.WithTLSClientConfig(cfg.TLSConfig))
	}
	if len(cfg.Headers) > 0 {
		opts = append(opts, otlptracehttp.WithHeaders(cfg.Headers))
	}

	exporter, err := otlptracehttp.New(ctx, opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("otlp: create HTTP trace exporter: %w", err)
	}
	return newProvider(ctx, cfg, exporter)
}

// NewGRPC creates a Tracer backed by an OTLP gRPC exporter.
// The returned shutdown function flushes and stops the provider. Pass a
// bounded context to it during application shutdown.
func NewGRPC(ctx context.Context, cfg Config) (*oteltracer.Tracer, func(context.Context) error, error) {
	if err := cfg.validate(); err != nil {
		return nil, nil, err
	}

	opts := []otlptracegrpc.Option{}
	if cfg.EndpointURL != "" {
		opts = append(opts, otlptracegrpc.WithEndpointURL(cfg.EndpointURL))
	} else if cfg.Endpoint != "" {
		opts = append(opts, otlptracegrpc.WithEndpoint(cfg.Endpoint))
	}
	if cfg.Insecure {
		opts = append(opts, otlptracegrpc.WithInsecure())
	}
	if cfg.TLSConfig != nil {
		opts = append(opts, otlptracegrpc.WithTLSCredentials(credentials.NewTLS(cfg.TLSConfig)))
	}
	if len(cfg.Headers) > 0 {
		opts = append(opts, otlptracegrpc.WithHeaders(cfg.Headers))
	}

	exporter, err := otlptracegrpc.New(ctx, opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("otlp: create gRPC trace exporter: %w", err)
	}
	return newProvider(ctx, cfg, exporter)
}

func (c Config) validate() error {
	if c.ServiceName == "" && c.Resource == nil {
		return ErrMissingServiceName
	}
	if c.Insecure && c.TLSConfig != nil {
		return ErrConflictingTLS
	}
	return nil
}

func newProvider(
	ctx context.Context,
	cfg Config,
	exporter sdktrace.SpanExporter,
) (*oteltracer.Tracer, func(context.Context) error, error) {
	res, err := buildResource(ctx, cfg)
	if err != nil {
		return nil, nil, err
	}

	batchOpts := []sdktrace.BatchSpanProcessorOption{}
	if cfg.BatchTimeout > 0 {
		batchOpts = append(batchOpts, sdktrace.WithBatchTimeout(cfg.BatchTimeout))
	}
	if cfg.MaxQueueSize > 0 {
		batchOpts = append(batchOpts, sdktrace.WithMaxQueueSize(cfg.MaxQueueSize))
	}
	if cfg.MaxExportBatchSize > 0 {
		batchOpts = append(batchOpts, sdktrace.WithMaxExportBatchSize(cfg.MaxExportBatchSize))
	}

	providerOpts := []sdktrace.TracerProviderOption{
		sdktrace.WithBatcher(exporter, batchOpts...),
		sdktrace.WithResource(res),
	}
	if cfg.Sampler != nil {
		providerOpts = append(providerOpts, sdktrace.WithSampler(cfg.Sampler))
	}
	provider := sdktrace.NewTracerProvider(providerOpts...)
	if cfg.SetGlobalProvider {
		otel.SetTracerProvider(provider)
	}

	tracer, err := oteltracer.New(provider.Tracer("zerohttp"))
	if err != nil {
		_ = provider.Shutdown(ctx)
		return nil, nil, err
	}

	shutdown := func(ctx context.Context) error {
		return provider.Shutdown(ctx)
	}
	return tracer, shutdown, nil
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
