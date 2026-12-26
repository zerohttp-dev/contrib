package otlp

import (
	"context"
	"fmt"
	"sync"

	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	metric "go.opentelemetry.io/otel/sdk/metric"
	"google.golang.org/grpc/credentials"
)

// Provider holds the MeterProvider and the cumulative ManualReader that backs
// the registry adapter's Gather method.
type Provider struct {
	MeterProvider *metric.MeterProvider

	// Reader is the cumulative ManualReader passed to
	// registry.RegistryConfig.Reader. It is nil when GatherReader is disabled.
	Reader *metric.ManualReader

	shutdownOnce sync.Once
	shutdownErr  error
}

// Shutdown flushes and stops the MeterProvider. It is idempotent and returns
// the first shutdown error on repeated calls.
func (p *Provider) Shutdown(ctx context.Context) error {
	if p == nil || p.MeterProvider == nil {
		return nil
	}
	p.shutdownOnce.Do(func() {
		p.shutdownErr = p.MeterProvider.Shutdown(ctx)
	})
	return p.shutdownErr
}

// NewGRPC creates a meter provider backed by an OTLP gRPC metric exporter.
func NewGRPC(ctx context.Context, cfg Config) (*Provider, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	res, err := buildResource(ctx, cfg)
	if err != nil {
		return nil, err
	}

	opts := []otlpmetricgrpc.Option{}
	if cfg.EndpointURL != "" {
		opts = append(opts, otlpmetricgrpc.WithEndpointURL(cfg.EndpointURL))
	} else if cfg.Endpoint != "" {
		opts = append(opts, otlpmetricgrpc.WithEndpoint(cfg.Endpoint))
	}
	if cfg.Insecure {
		opts = append(opts, otlpmetricgrpc.WithInsecure())
	}
	if cfg.TLSConfig != nil {
		opts = append(opts, otlpmetricgrpc.WithTLSCredentials(credentials.NewTLS(cfg.TLSConfig)))
	}
	if len(cfg.Headers) > 0 {
		opts = append(opts, otlpmetricgrpc.WithHeaders(cfg.Headers))
	}
	if compressor, ok := compressionOption(cfg); ok {
		opts = append(opts, otlpmetricgrpc.WithCompressor(compressor))
	}
	if cfg.TemporalitySelector != nil {
		opts = append(opts, otlpmetricgrpc.WithTemporalitySelector(cfg.TemporalitySelector))
	}

	exporter, err := otlpmetricgrpc.New(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("otlp: create gRPC metric exporter: %w", err)
	}
	return newProviderWithResource(cfg, res, exporter), nil
}

// NewHTTP creates a meter provider backed by an OTLP HTTP metric exporter.
func NewHTTP(ctx context.Context, cfg Config) (*Provider, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	res, err := buildResource(ctx, cfg)
	if err != nil {
		return nil, err
	}

	opts := []otlpmetrichttp.Option{}
	if cfg.EndpointURL != "" {
		opts = append(opts, otlpmetrichttp.WithEndpointURL(cfg.EndpointURL))
	} else if cfg.Endpoint != "" {
		opts = append(opts, otlpmetrichttp.WithEndpoint(cfg.Endpoint))
	}
	if cfg.Insecure {
		opts = append(opts, otlpmetrichttp.WithInsecure())
	}
	if cfg.TLSConfig != nil {
		opts = append(opts, otlpmetrichttp.WithTLSClientConfig(cfg.TLSConfig))
	}
	if len(cfg.Headers) > 0 {
		opts = append(opts, otlpmetrichttp.WithHeaders(cfg.Headers))
	}
	if compressor, ok := compressionOption(cfg); ok {
		if compressor == "gzip" {
			opts = append(opts, otlpmetrichttp.WithCompression(otlpmetrichttp.GzipCompression))
		} else {
			opts = append(opts, otlpmetrichttp.WithCompression(otlpmetrichttp.NoCompression))
		}
	}
	if cfg.TemporalitySelector != nil {
		opts = append(opts, otlpmetrichttp.WithTemporalitySelector(cfg.TemporalitySelector))
	}

	exporter, err := otlpmetrichttp.New(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("otlp: create HTTP metric exporter: %w", err)
	}
	return newProviderWithResource(cfg, res, exporter), nil
}
