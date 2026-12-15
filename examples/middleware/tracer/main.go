package main

import (
	"context"
	"log"
	"net/http"
	"time"

	otlpsetup "go.zerohttp.dev/contrib/middleware/tracer/otel/otlp/v2"
	zh "go.zerohttp.dev/zerohttp/v2"
	ztracer "go.zerohttp.dev/zerohttp/v2/middleware/tracer"
	"go.zerohttp.dev/zerohttp/v2/trace"
)

func main() {
	ctx := context.Background()

	// Setup tracer with an OTLP HTTP exporter.
	tracerImpl, shutdown, err := otlpsetup.NewHTTP(ctx, otlpsetup.Config{
		ServiceName: "zerohttp-example",
		Endpoint:    "localhost:4318",
		Insecure:    true,
	})
	if err != nil {
		log.Fatalf("Failed to create tracer: %v", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdown(shutdownCtx)
	}()

	log.Fatal(newApp(tracerImpl).Start(ctx))
}

func newApp(t trace.Tracer) *zh.Server {
	app := zh.New(zh.Config{Tracer: ztracer.Config{TracerField: t}})

	app.GET("/", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		return zh.Render.JSON(w, http.StatusOK, map[string]string{"message": "Hello!"})
	}))

	app.GET("/error", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		return zh.Render.JSON(w, http.StatusInternalServerError, map[string]string{"error": "Oops"})
	}))

	return app
}
