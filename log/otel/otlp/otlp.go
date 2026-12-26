package otlp

import (
	"context"
	"fmt"
	"log/slog"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	zhtrace "go.zerohttp.dev/zerohttp/v2/trace"
	"google.golang.org/grpc/credentials"
)

// NewGRPC creates an slog.Handler backed by an OTLP gRPC log exporter.
// The returned shutdown function flushes and stops the provider.
func NewGRPC(ctx context.Context, cfg Config) (slog.Handler, func(context.Context) error, error) {
	if err := cfg.validate(); err != nil {
		return nil, nil, err
	}
	res, err := buildResource(ctx, cfg)
	if err != nil {
		return nil, nil, err
	}

	opts := []otlploggrpc.Option{}
	if cfg.EndpointURL != "" {
		opts = append(opts, otlploggrpc.WithEndpointURL(cfg.EndpointURL))
	} else if cfg.Endpoint != "" {
		opts = append(opts, otlploggrpc.WithEndpoint(cfg.Endpoint))
	}
	if cfg.Insecure {
		opts = append(opts, otlploggrpc.WithInsecure())
	}
	if cfg.TLSConfig != nil {
		opts = append(opts, otlploggrpc.WithTLSCredentials(credentials.NewTLS(cfg.TLSConfig)))
	}
	if len(cfg.Headers) > 0 {
		opts = append(opts, otlploggrpc.WithHeaders(cfg.Headers))
	}
	if compressor, ok := compressionOption(cfg); ok {
		opts = append(opts, otlploggrpc.WithCompressor(compressor))
	}

	exporter, err := otlploggrpc.New(ctx, opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("otlp: create gRPC log exporter: %w", err)
	}
	h, shutdown := newHandlerWithResource(cfg, res, exporter)
	return h, shutdown, nil
}

// NewHTTP creates an slog.Handler backed by an OTLP HTTP log exporter.
// The returned shutdown function flushes and stops the provider.
func NewHTTP(ctx context.Context, cfg Config) (slog.Handler, func(context.Context) error, error) {
	if err := cfg.validate(); err != nil {
		return nil, nil, err
	}
	res, err := buildResource(ctx, cfg)
	if err != nil {
		return nil, nil, err
	}

	opts := []otlploghttp.Option{}
	if cfg.EndpointURL != "" {
		opts = append(opts, otlploghttp.WithEndpointURL(cfg.EndpointURL))
	} else if cfg.Endpoint != "" {
		opts = append(opts, otlploghttp.WithEndpoint(cfg.Endpoint))
	}
	if cfg.Insecure {
		opts = append(opts, otlploghttp.WithInsecure())
	}
	if cfg.TLSConfig != nil {
		opts = append(opts, otlploghttp.WithTLSClientConfig(cfg.TLSConfig))
	}
	if len(cfg.Headers) > 0 {
		opts = append(opts, otlploghttp.WithHeaders(cfg.Headers))
	}
	if compressor, ok := compressionOption(cfg); ok {
		if compressor == "gzip" {
			opts = append(opts, otlploghttp.WithCompression(otlploghttp.GzipCompression))
		} else {
			opts = append(opts, otlploghttp.WithCompression(otlploghttp.NoCompression))
		}
	}

	exporter, err := otlploghttp.New(ctx, opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("otlp: create HTTP log exporter: %w", err)
	}
	h, shutdown := newHandlerWithResource(cfg, res, exporter)
	return h, shutdown, nil
}

func newHandler(ctx context.Context, cfg Config, exporter sdklog.Exporter) (slog.Handler, func(context.Context) error, error) {
	res, err := buildResource(ctx, cfg)
	if err != nil {
		return nil, nil, err
	}
	h, shutdown := newHandlerWithResource(cfg, res, exporter)
	return h, shutdown, nil
}

func newHandlerWithResource(cfg Config, res *resource.Resource, exporter sdklog.Exporter) (slog.Handler, func(context.Context) error) {
	batchOpts := []sdklog.BatchProcessorOption{}
	if cfg.ExportInterval > 0 {
		batchOpts = append(batchOpts, sdklog.WithExportInterval(cfg.ExportInterval))
	}
	if cfg.ExportTimeout > 0 {
		batchOpts = append(batchOpts, sdklog.WithExportTimeout(cfg.ExportTimeout))
	}
	if cfg.MaxQueueSize > 0 {
		batchOpts = append(batchOpts, sdklog.WithMaxQueueSize(cfg.MaxQueueSize))
	}
	if cfg.MaxExportBatchSize > 0 {
		batchOpts = append(batchOpts, sdklog.WithExportMaxBatchSize(cfg.MaxExportBatchSize))
	}

	processor := sdklog.NewBatchProcessor(exporter, batchOpts...)
	provider := sdklog.NewLoggerProvider(
		sdklog.WithResource(res),
		sdklog.WithProcessor(processor),
	)
	if cfg.SetGlobalProvider {
		otel.SetLoggerProvider(provider)
	}

	inner := otelslog.NewHandler(cfg.scopeName(), otelslog.WithLoggerProvider(provider))
	extractor := cfg.TraceContextExtractor
	if extractor == nil {
		extractor = zhtrace.SpanContextFromContext
	}
	h := &handler{
		inner:     inner,
		minLevel:  cfg.MinLevel,
		extractor: extractor,
	}
	return h, idempotentShutdown(provider.Shutdown)
}
