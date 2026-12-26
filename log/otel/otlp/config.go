package otlp

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	zhtrace "go.zerohttp.dev/zerohttp/v2/trace"
)

var (
	// ErrMissingServiceName is returned when Config.ServiceName is empty and
	// Config.Resource is nil.
	ErrMissingServiceName = errors.New("otlp: service name is required")

	// ErrConflictingTLS is returned when Insecure and TLSConfig are both set.
	ErrConflictingTLS = errors.New("otlp: Insecure and TLSConfig are mutually exclusive")
)

// Config configures an OTLP log provider and handler.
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

	// Resource is the log resource. When set, it takes precedence over
	// ServiceName, ResourceAttributes, and ResourceDetectors.
	Resource *resource.Resource

	// ResourceDetectors add resource attributes from the environment or a
	// cloud provider. ServiceName is always added unless Resource is set.
	ResourceDetectors []resource.Detector

	// ResourceAttributes add attributes to the default resource.
	ResourceAttributes []attribute.KeyValue

	// ScopeName is the instrumentation scope name. Empty uses "zerohttp".
	ScopeName string

	// MinLevel filters records before export. Zero means slog.LevelInfo.
	MinLevel slog.Level

	// ExportInterval is the maximum delay before a batch is exported. Zero
	// uses the SDK default.
	ExportInterval time.Duration

	// ExportTimeout is the duration after which a batch export is canceled.
	// Zero uses the SDK default.
	ExportTimeout time.Duration

	// MaxQueueSize is the maximum number of log records queued for export.
	// Zero uses the SDK default.
	MaxQueueSize int

	// MaxExportBatchSize is the maximum number of log records per export.
	// Zero uses the SDK default.
	MaxExportBatchSize int

	// TraceContextExtractor supplies a zerohttp trace context when the request
	// context has no native OpenTelemetry span. nil uses
	// zhtrace.SpanContextFromContext.
	TraceContextExtractor func(context.Context) (zhtrace.TraceContext, bool)

	// SetGlobalProvider installs the provider as otel.GetLoggerProvider().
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

func (c Config) scopeName() string {
	if c.ScopeName == "" {
		return "zerohttp"
	}
	return c.ScopeName
}

func idempotentShutdown(shutdown func(context.Context) error) func(context.Context) error {
	var (
		once sync.Once
		err  error
	)
	return func(ctx context.Context) error {
		once.Do(func() {
			err = shutdown(ctx)
		})
		return err
	}
}
