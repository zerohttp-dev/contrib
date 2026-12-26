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
	otelmetrics "go.zerohttp.dev/contrib/metrics/otel/v2"
	oteltracer "go.zerohttp.dev/contrib/middleware/tracer/otel/v2"
	zlog "go.zerohttp.dev/zerohttp/v2/log"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func TestOTelExample(t *testing.T) {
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

	var logBuf bytes.Buffer
	jsonHandler := slog.NewJSONHandler(&logBuf, nil)
	logger := slog.New(zlog.NewTraceHandler(jsonHandler,
		zlog.WithTraceContextExtractor(oteltracer.TraceContextFromContext)))

	app := newApp(tracer, observer, logger)

	w := zhtest.Serve(app, zhtest.NewRequest(http.MethodGet, "/orders/42").Build())
	zhtest.AssertWith(t, w).IsSuccess().JSONPathEqual("id", "42")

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

	if spans := exporter.GetSpans(); len(spans) != 1 || spans[0].Name != "GET /orders/{id}" {
		t.Fatalf("spans = %+v", spans)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	names := make(map[string]bool)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			names[m.Name] = true
		}
	}
	for _, want := range []string{
		"http.server.request.duration",
		"http.server.request.body.size",
		"http.server.response.body.size",
		"http.server.active_requests",
	} {
		if !names[want] {
			t.Errorf("metric %q missing from collected metrics: %v", want, names)
		}
	}
	if names["http_requests_total"] {
		t.Errorf("observer-only mode should not emit legacy registry metrics: %v", names)
	}
}
