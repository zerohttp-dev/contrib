package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	otelregistry "go.zerohttp.dev/contrib/metrics/otel/registry/v2"
	otelmetrics "go.zerohttp.dev/contrib/metrics/otel/v2"
	oteltracer "go.zerohttp.dev/contrib/middleware/tracer/otel/v2"
	zlog "go.zerohttp.dev/zerohttp/v2/log"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func TestObservabilityExample(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tracerProvider := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	)
	t.Cleanup(func() { _ = tracerProvider.Shutdown(context.Background()) })
	tracer, err := oteltracer.New(tracerProvider.Tracer("example"))
	if err != nil {
		t.Fatalf("new tracer: %v", err)
	}

	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = meterProvider.Shutdown(context.Background()) })
	observer, err := otelmetrics.NewObserver(otelmetrics.Config{
		MeterProvider:        meterProvider,
		RecordBodySize:       true,
		RecordActiveRequests: true,
	})
	if err != nil {
		t.Fatalf("new observer: %v", err)
	}
	reg, err := otelregistry.NewRegistry(otelregistry.RegistryConfig{
		MeterProvider: meterProvider,
		Reader:        reader,
		Ignore:        zhmetrics.BuiltinHTTPMetricNames(),
	})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}

	var logBuf bytes.Buffer
	jsonHandler := slog.NewJSONHandler(&logBuf, nil)
	logger := slog.New(zlog.NewTraceHandler(jsonHandler,
		zlog.WithTraceContextExtractor(oteltracer.TraceContextFromContext)))

	app := newApp(tracer, observer, reg, logger)

	w := zhtest.Serve(app, zhtest.NewRequest(http.MethodGet, "/orders/42").Build())
	zhtest.AssertWith(t, w).IsSuccess().JSONPathEqual("id", "42")

	// JSON logs carry trace_id and span_id through the trace-aware handler.
	var entry map[string]any
	for line := range strings.SplitSeq(logBuf.String(), "\n") {
		if !strings.Contains(line, `"order fetched"`) {
			continue
		}
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("decode log: %v (%s)", err, line)
		}
	}
	if entry == nil {
		t.Fatalf("order fetched log missing: %s", logBuf.String())
	}
	if entry["trace_id"] == "" || entry["span_id"] == "" {
		t.Fatalf("trace fields missing from log: %v", entry)
	}
	if entry["order_id"] != "42" {
		t.Fatalf("order_id = %v", entry["order_id"])
	}
	if spans := exporter.GetSpans(); len(spans) != 1 || spans[0].Name != "GET /orders/{id}" {
		t.Fatalf("spans = %+v", spans)
	}

	// OTLP semconv metrics were recorded by the observer.
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	foundDuration := false
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "http.server.request.duration" {
				foundDuration = true
			}
		}
	}
	if !foundDuration {
		t.Fatalf("http.server.request.duration missing from collected metrics")
	}

	// Registry adapter feeds /metrics and keeps the custom counter while the
	// Ignore list suppresses the legacy HTTP metric names.
	w = zhtest.Serve(app, zhtest.NewRequest(http.MethodGet, "/metrics").Build())
	zhtest.AssertWith(t, w).IsSuccess()
	metricsBody := w.Body.String()
	if !strings.Contains(metricsBody, `orders_processed_total{status="ok"} 1`) {
		t.Fatalf("/metrics missing custom counter:\n%s", metricsBody)
	}
	if strings.Contains(metricsBody, "http_requests_total") {
		t.Fatalf("/metrics should not include ignored legacy metrics:\n%s", metricsBody)
	}

	families, err := reg.GatherContext(context.Background())
	if err != nil {
		t.Fatalf("GatherContext: %v", err)
	}
	foundOrders := false
	for _, f := range families {
		if f.Name == "orders_processed_total" && len(f.Metrics) == 1 && f.Metrics[0].Counter == 1 {
			foundOrders = true
		}
	}
	if !foundOrders {
		t.Fatalf("orders_processed_total missing: %+v", families)
	}
}
