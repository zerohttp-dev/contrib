package main

import (
	"context"
	"log"
	"net/http"

	oteltracer "go.zerohttp.dev/contrib/middleware/tracer/otel/v2"
	zh "go.zerohttp.dev/zerohttp/v2"
	ztracer "go.zerohttp.dev/zerohttp/v2/middleware/tracer"
)

func main() {
	ctx := context.Background()

	// Setup tracer with default OTLP HTTP exporter
	tracerImpl, shutdown, err := oteltracer.NewHTTPDefault(ctx, "zerohttp-example", "localhost:4318", true)
	if err != nil {
		log.Fatalf("Failed to create tracer: %v", err)
	}
	defer shutdown()

	app := zh.New(zh.Config{Tracer: ztracer.Config{TracerField: tracerImpl}})

	app.GET("/", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		return zh.Render.JSON(w, http.StatusOK, map[string]string{"message": "Hello!"})
	}))

	app.GET("/error", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		return zh.Render.JSON(w, http.StatusInternalServerError, map[string]string{"error": "Oops"})
	}))

	log.Fatal(app.Start(ctx))
}
