// Command otel demonstrates an OpenTelemetry-only setup: the HTTP
// semantic-convention observer records RED metrics, traces and logs export over
// OTLP, and no Prometheus registry or /metrics endpoint is created.
package main

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"os"
	"time"

	otlplog "go.zerohttp.dev/contrib/log/otel/otlp/v2"
	otlpmetrics "go.zerohttp.dev/contrib/metrics/otel/otlp/v2"
	otelmetrics "go.zerohttp.dev/contrib/metrics/otel/v2"
	otlptracer "go.zerohttp.dev/contrib/middleware/tracer/otel/otlp/v2"
	oteltracer "go.zerohttp.dev/contrib/middleware/tracer/otel/v2"
	zh "go.zerohttp.dev/zerohttp/v2"
	zlog "go.zerohttp.dev/zerohttp/v2/log"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
	ztracer "go.zerohttp.dev/zerohttp/v2/middleware/tracer"
	"go.zerohttp.dev/zerohttp/v2/trace"
)

func main() {
	ctx := context.Background()

	metricsProvider, err := otlpmetrics.NewHTTP(ctx, otlpmetrics.Config{
		ServiceName:  "zerohttp-otel-example",
		Endpoint:     "localhost:4318",
		Insecure:     true,
		GatherReader: new(false), // observer-only mode does not need Gather
	})
	if err != nil {
		log.Fatalf("Failed to create metrics provider: %v", err)
	}
	defer shutdown("metrics", metricsProvider.Shutdown)

	appTracer, shutdownTraces, err := otlptracer.NewHTTP(ctx, otlptracer.Config{
		ServiceName: "zerohttp-otel-example",
		Endpoint:    "localhost:4318",
		Insecure:    true,
	})
	if err != nil {
		log.Fatalf("Failed to create tracer: %v", err)
	}
	defer shutdown("traces", shutdownTraces)

	otlpLogs, shutdownLogs, err := otlplog.NewHTTP(ctx, otlplog.Config{
		ServiceName: "zerohttp-otel-example",
		Endpoint:    "localhost:4318",
		Insecure:    true,
		MinLevel:    slog.LevelInfo,
	})
	if err != nil {
		log.Fatalf("Failed to create log handler: %v", err)
	}
	defer shutdown("logs", shutdownLogs)

	observer, err := otelmetrics.NewObserver(otelmetrics.Config{
		MeterProvider:        metricsProvider.MeterProvider,
		RecordBodySize:       true,
		RecordActiveRequests: true,
	})
	if err != nil {
		log.Fatalf("Failed to create metrics observer: %v", err)
	}

	// The OTLP branch gets LogRecord TraceID/SpanID from the SDK. Only the JSON
	// branch needs the trace attributes injected by NewTraceHandler.
	jsonHandler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})
	logger := slog.New(zlog.NewFanoutHandler(
		otlpLogs,
		zlog.NewTraceHandler(jsonHandler,
			zlog.WithTraceContextExtractor(oteltracer.TraceContextFromContext)),
	))

	app := newApp(appTracer, observer, logger)
	log.Fatal(app.Start(ctx))
}

func shutdown(name string, fn func(context.Context) error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := fn(ctx); err != nil {
		log.Printf("Failed to shut down %s: %v", name, err)
	}
}

func newApp[T trace.Tracer](appTracer T, observer zhmetrics.RequestObserver, logger *slog.Logger) *zh.Server {
	app := zh.New(zh.Config{
		Logger: logger,
		Tracer: ztracer.Config{TracerField: appTracer},
		Metrics: zhmetrics.Config{
			Enabled:  new(true),
			Observer: observer, // omit Registry for observer-only mode
		},
	})

	app.GET("/orders/{id}", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		id := r.PathValue("id")
		zlog.FromContext(r.Context()).InfoContext(r.Context(), "order fetched", "order_id", id)
		return zh.Render.JSON(w, http.StatusOK, map[string]string{"id": id})
	}))

	app.GET("/error", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		return errors.New("boom")
	}))

	return app
}
