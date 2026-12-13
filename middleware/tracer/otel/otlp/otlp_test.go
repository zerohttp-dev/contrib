package otlp

import (
	"context"
	"crypto/tls"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func TestNewHTTP(t *testing.T) {
	ctx := context.Background()
	tracer, shutdown, err := NewHTTP(ctx, Config{
		ServiceName: "test-service",
		Endpoint:    "localhost:4318",
		Insecure:    true,
	})
	zhtest.AssertNoError(t, err)
	zhtest.AssertNotNil(t, tracer)
	zhtest.AssertNotNil(t, shutdown)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	zhtest.AssertNoError(t, shutdown(shutdownCtx))
}

func TestNewGRPC(t *testing.T) {
	ctx := context.Background()
	tracer, shutdown, err := NewGRPC(ctx, Config{
		ServiceName: "test-service",
		Endpoint:    "localhost:4317",
		Insecure:    true,
	})
	zhtest.AssertNoError(t, err)
	zhtest.AssertNotNil(t, tracer)
	zhtest.AssertNotNil(t, shutdown)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	zhtest.AssertNoError(t, shutdown(shutdownCtx))
}

func TestNewHTTP_EndpointURL(t *testing.T) {
	tracer, shutdown, err := NewHTTP(context.Background(), Config{
		ServiceName: "test-service",
		EndpointURL: "http://localhost:4318/v1/traces",
	})
	zhtest.AssertNoError(t, err)
	zhtest.AssertNotNil(t, tracer)
	zhtest.AssertNotNil(t, shutdown)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	zhtest.AssertNoError(t, shutdown(shutdownCtx))
}

func TestConfigValidation(t *testing.T) {
	t.Run("missing service name", func(t *testing.T) {
		_, _, err := NewHTTP(context.Background(), Config{})
		zhtest.AssertErrorIs(t, err, ErrMissingServiceName)
	})

	t.Run("conflicting TLS", func(t *testing.T) {
		_, _, err := NewHTTP(context.Background(), Config{
			ServiceName: "test-service",
			Insecure:    true,
			TLSConfig:   &tls.Config{MinVersion: tls.VersionTLS12},
		})
		zhtest.AssertErrorIs(t, err, ErrConflictingTLS)
	})
}

func TestNewHTTP_DoesNotSetGlobalProvider(t *testing.T) {
	before := otel.GetTracerProvider()

	tracer, shutdown, err := NewHTTP(context.Background(), Config{
		ServiceName: "test-service",
		Endpoint:    "localhost:4318",
		Insecure:    true,
	})
	zhtest.AssertNoError(t, err)
	zhtest.AssertNotNil(t, tracer)
	zhtest.AssertTrue(t, otel.GetTracerProvider() == before)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = shutdown(shutdownCtx)
}
