package main

import (
	"context"
	"net/http"
	"testing"

	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltracer "go.zerohttp.dev/contrib/middleware/tracer/otel/v2"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func testTracer(t *testing.T) (*tracetest.InMemoryExporter, http.Handler) {
	t.Helper()
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
	})
	tracer, err := oteltracer.New(provider.Tracer("test"))
	if err != nil {
		t.Fatalf("new tracer: %v", err)
	}
	return exporter, newApp(tracer)
}

func TestSuccessfulRequestCreatesSpan(t *testing.T) {
	exporter, app := testTracer(t)

	w := zhtest.Serve(app, zhtest.NewRequest(http.MethodGet, "/").Build())
	zhtest.AssertWith(t, w).
		IsSuccess().
		JSONPathEqual("message", "Hello!")

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("expected one span, got %d", len(spans))
	}
	if spans[0].Name != "GET /" {
		t.Fatalf("unexpected span name %q", spans[0].Name)
	}
}

func TestErrorRequestMarksSpanError(t *testing.T) {
	exporter, app := testTracer(t)

	w := zhtest.Serve(app, zhtest.NewRequest(http.MethodGet, "/error").Build())
	zhtest.AssertWith(t, w).Status(http.StatusInternalServerError)

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("expected one span, got %d", len(spans))
	}
	if spans[0].Status.Code != codes.Error {
		t.Fatalf("expected error span status, got %v", spans[0].Status.Code)
	}
}
