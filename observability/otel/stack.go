package otelstack

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	otlplog "go.zerohttp.dev/contrib/log/otel/otlp/v2"
	otlpmetrics "go.zerohttp.dev/contrib/metrics/otel/otlp/v2"
	otelregistry "go.zerohttp.dev/contrib/metrics/otel/registry/v2"
	otelmetrics "go.zerohttp.dev/contrib/metrics/otel/v2"
	zcotlp "go.zerohttp.dev/contrib/middleware/tracer/otel/otlp/v2"
	oteltracer "go.zerohttp.dev/contrib/middleware/tracer/otel/v2"
	zlog "go.zerohttp.dev/zerohttp/v2/log"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
	zhtrace "go.zerohttp.dev/zerohttp/v2/trace"
)

const (
	defaultShutdownTimeout = 5 * time.Second
	serviceInstanceIDKey   = "service.instance.id"
)

var (
	createLogHandler      = defaultLogHandler
	createTracer          = defaultTracer
	createMetricsProvider = defaultMetricsProvider
	createObserver        = otelmetrics.NewObserver
	createRegistry        = otelregistry.NewRegistry
	lookupHostname        = os.Hostname
)

// Stack holds the observability components created by New.
type Stack struct {
	// Logger writes trace-correlated JSON logs to Config.LogWriter. When
	// Enabled is true, records are also exported over OTLP.
	Logger *slog.Logger

	// Tracer is the OTLP-backed zerohttp tracer. Nil when Enabled is false.
	Tracer zhtrace.Tracer

	// Observer records OpenTelemetry HTTP server metrics. Nil when Enabled is
	// false.
	Observer zhmetrics.RequestObserver

	// Registry exports zerohttp registry metrics through OpenTelemetry. Nil
	// when Enabled is false.
	Registry zhmetrics.Registry

	// MeterProvider is the OTLP-backed meter provider. Nil when Enabled is
	// false.
	MeterProvider metric.MeterProvider

	shutdownOnce sync.Once
	shutdownErr  error
	shutdownFns  []func(context.Context) error
}

// New builds the observability stack. When cfg.Enabled is false, only a
// trace-correlated JSON logger is created. When cfg.Enabled is true, OTLP log,
// trace, and metric providers are configured along with the HTTP observer and
// metrics registry adapter. Any providers created before a later setup failure
// are shut down before the error is returned.
func New(ctx context.Context, cfg Config) (*Stack, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	stack := &Stack{Logger: newLogger(cfg, nil)}
	if !cfg.Enabled {
		return stack, nil
	}

	protocol, err := normalizeProtocol(cfg.Protocol)
	if err != nil {
		return nil, err
	}
	attrs := stackResourceAttributes(cfg)

	logHandler, shutdownLogs, err := createLogHandler(ctx, protocol, otlplog.Config{
		ServiceName:        cfg.ServiceName,
		Endpoint:           cfg.Endpoint,
		Insecure:           cfg.Insecure,
		MinLevel:           cfg.LogLevel,
		ExportInterval:     cfg.ExportInterval,
		ResourceAttributes: attrs,
	})
	if err != nil {
		return nil, fmt.Errorf("observability/otel: create log handler: %w", err)
	}
	stack.addShutdown(shutdownLogs)
	stack.Logger = newLogger(cfg, logHandler)

	tracerImpl, shutdownTraces, err := createTracer(ctx, protocol, zcotlp.Config{
		ServiceName:        cfg.ServiceName,
		Endpoint:           cfg.Endpoint,
		Insecure:           cfg.Insecure,
		BatchTimeout:       cfg.ExportInterval,
		ResourceAttributes: attrs,
	})
	if err != nil {
		stack.shutdownAfterError(ctx)
		return nil, fmt.Errorf("observability/otel: create tracer: %w", err)
	}
	stack.Tracer = tracerImpl
	stack.addShutdown(shutdownTraces)

	provider, err := createMetricsProvider(ctx, protocol, otlpmetrics.Config{
		ServiceName:        cfg.ServiceName,
		Endpoint:           cfg.Endpoint,
		Insecure:           cfg.Insecure,
		Interval:           cfg.ExportInterval,
		ResourceAttributes: attrs,
	})
	if err != nil {
		stack.shutdownAfterError(ctx)
		return nil, fmt.Errorf("observability/otel: create metrics provider: %w", err)
	}
	stack.MeterProvider = provider.MeterProvider
	stack.addShutdown(provider.Shutdown)

	observer, err := createObserver(otelmetrics.Config{
		MeterProvider:        provider.MeterProvider,
		RecordBodySize:       true,
		RecordActiveRequests: true,
	})
	if err != nil {
		stack.shutdownAfterError(ctx)
		return nil, fmt.Errorf("observability/otel: create metrics observer: %w", err)
	}
	stack.Observer = observer

	registry, err := createRegistry(otelregistry.RegistryConfig{
		MeterProvider: provider.MeterProvider,
		Reader:        provider.Reader,
		Ignore:        zhmetrics.BuiltinHTTPMetricNames(),
	})
	if err != nil {
		stack.shutdownAfterError(ctx)
		return nil, fmt.Errorf("observability/otel: create metrics registry: %w", err)
	}
	stack.Registry = registry

	return stack, nil
}

// Close flushes and stops the OTLP providers with a 5 second timeout. It is
// safe to call multiple times.
func (s *Stack) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
	defer cancel()
	return s.Shutdown(ctx)
}

// Shutdown flushes and stops the OTLP providers. It is safe to call multiple
// times and returns the first joined shutdown error. A nil Stack is a no-op.
func (s *Stack) Shutdown(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.shutdownOnce.Do(func() {
		errs := make([]error, 0, len(s.shutdownFns))
		for _, fn := range s.shutdownFns {
			errs = append(errs, fn(ctx))
		}
		s.shutdownErr = errors.Join(errs...)
	})
	return s.shutdownErr
}

func (s *Stack) addShutdown(fn func(context.Context) error) {
	s.shutdownFns = append(s.shutdownFns, fn)
}

func (s *Stack) shutdownAfterError(ctx context.Context) {
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultShutdownTimeout)
	defer cancel()
	_ = s.Shutdown(shutdownCtx)
}

func newLogger(cfg Config, otlpHandler slog.Handler) *slog.Logger {
	writer := cfg.LogWriter
	if writer == nil {
		writer = os.Stdout
	}
	stdout := zlog.NewTraceHandler(
		slog.NewJSONHandler(writer, &slog.HandlerOptions{Level: cfg.LogLevel}),
		zlog.WithTraceContextExtractor(oteltracer.TraceContextFromContext),
	)
	if otlpHandler != nil {
		return slog.New(zlog.NewFanoutHandler(otlpHandler, stdout))
	}
	return slog.New(stdout)
}

func stackResourceAttributes(cfg Config) []attribute.KeyValue {
	attrs := make([]attribute.KeyValue, 0, len(cfg.ResourceAttributes)+1)
	for _, attr := range cfg.ResourceAttributes {
		if string(attr.Key) == serviceInstanceIDKey {
			continue
		}
		attrs = append(attrs, attr)
	}
	id := cfg.ServiceInstanceID
	if id == "" {
		id = defaultInstanceID()
	}
	attrs = append(attrs, attribute.String(serviceInstanceIDKey, id))
	return attrs
}

// defaultInstanceID identifies this process in the service.instance.id
// resource attribute. Values are promoted to the Prometheus instance label,
// which the Grafana RED dashboards filter on.
func defaultInstanceID() string {
	hostname, err := lookupHostname()
	if err != nil || hostname == "" {
		return fmt.Sprintf("pid-%d", os.Getpid())
	}
	return hostname
}

// normalizeProtocol returns the OTLP transport name or an error for unknown
// protocols.
func normalizeProtocol(protocol string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(protocol)) {
	case "", "grpc":
		return "grpc", nil
	case "http":
		return "http", nil
	default:
		return "", fmt.Errorf("observability/otel: unsupported protocol %q (use grpc or http)", protocol)
	}
}

func defaultLogHandler(ctx context.Context, protocol string, cfg otlplog.Config) (slog.Handler, func(context.Context) error, error) {
	if protocol == "http" {
		return otlplog.NewHTTP(ctx, cfg)
	}
	return otlplog.NewGRPC(ctx, cfg)
}

func defaultTracer(ctx context.Context, protocol string, cfg zcotlp.Config) (*oteltracer.Tracer, func(context.Context) error, error) {
	if protocol == "http" {
		return zcotlp.NewHTTP(ctx, cfg)
	}
	return zcotlp.NewGRPC(ctx, cfg)
}

func defaultMetricsProvider(ctx context.Context, protocol string, cfg otlpmetrics.Config) (*otlpmetrics.Provider, error) {
	if protocol == "http" {
		return otlpmetrics.NewHTTP(ctx, cfg)
	}
	return otlpmetrics.NewGRPC(ctx, cfg)
}
