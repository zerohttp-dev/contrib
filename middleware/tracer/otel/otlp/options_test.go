package otlp

import (
	"context"
	"crypto/tls"
	"errors"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

type failingDetector struct{}

func (failingDetector) Detect(context.Context) (*resource.Resource, error) {
	return nil, errors.New("detector failed")
}

func shutdownNow(t *testing.T, shutdown func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	zhtest.AssertNoError(t, shutdown(ctx))
}

func TestNewHTTP_AllOptions(t *testing.T) {
	before := otel.GetTracerProvider()
	t.Cleanup(func() { otel.SetTracerProvider(before) })

	tracer, shutdown, err := NewHTTP(context.Background(), Config{
		ServiceName:        "test-service",
		Endpoint:           "localhost:4318",
		TLSConfig:          &tls.Config{MinVersion: tls.VersionTLS12},
		Headers:            map[string]string{"x-test-header": "value"},
		Sampler:            sdktrace.AlwaysSample(),
		ResourceAttributes: []attribute.KeyValue{attribute.String("deployment.environment", "test")},
		BatchTimeout:       10 * time.Millisecond,
		MaxQueueSize:       128,
		MaxExportBatchSize: 16,
		SetGlobalProvider:  true,
	})
	zhtest.AssertNoError(t, err)
	zhtest.AssertNotNil(t, tracer)
	zhtest.AssertNotNil(t, shutdown)
	zhtest.AssertTrue(t, otel.GetTracerProvider() != before)

	shutdownNow(t, shutdown)
}

func TestNewGRPC_AllOptions(t *testing.T) {
	tracer, shutdown, err := NewGRPC(context.Background(), Config{
		ServiceName: "test-service",
		EndpointURL: "https://localhost:4317",
		TLSConfig:   &tls.Config{MinVersion: tls.VersionTLS12},
		Headers:     map[string]string{"x-test-header": "value"},
	})
	zhtest.AssertNoError(t, err)
	zhtest.AssertNotNil(t, tracer)
	zhtest.AssertNotNil(t, shutdown)

	shutdownNow(t, shutdown)
}

func TestNewHTTP_ResourceOverride(t *testing.T) {
	res := resource.NewSchemaless(attribute.String("service.name", "explicit"))
	tracer, shutdown, err := NewHTTP(context.Background(), Config{
		Resource: res,
		Endpoint: "localhost:4318",
		Insecure: true,
	})
	zhtest.AssertNoError(t, err)
	zhtest.AssertNotNil(t, tracer)
	zhtest.AssertNotNil(t, shutdown)

	shutdownNow(t, shutdown)
}

func TestNewHTTP_ResourceDetectorError(t *testing.T) {
	_, _, err := NewHTTP(context.Background(), Config{
		ServiceName:       "test-service",
		Endpoint:          "localhost:4318",
		Insecure:          true,
		ResourceDetectors: []resource.Detector{failingDetector{}},
	})
	zhtest.AssertError(t, err)
	zhtest.AssertErrorContains(t, err, "create resource")
}

func TestBuildResource_DetectorError(t *testing.T) {
	_, err := buildResource(context.Background(), Config{
		ServiceName:       "test-service",
		ResourceDetectors: []resource.Detector{failingDetector{}},
	})
	zhtest.AssertErrorContains(t, err, "detector failed")
}

func TestBuildResource_Override(t *testing.T) {
	res := resource.NewSchemaless(attribute.String("service.name", "explicit"))
	got, err := buildResource(context.Background(), Config{Resource: res})
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, got == res)
}
