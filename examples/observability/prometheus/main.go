// Command prometheus demonstrates zerohttp's built-in Prometheus-compatible
// metrics with the default in-process registry and /metrics endpoint.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"

	zh "go.zerohttp.dev/zerohttp/v2"
	zhmetrics "go.zerohttp.dev/zerohttp/v2/metrics"
)

func main() {
	log.Fatal(newApp().Start(context.Background()))
}

func newApp() *zh.Server {
	app := zh.New(zh.Config{
		Metrics: zhmetrics.Config{
			Enabled:    new(true),
			ServerAddr: new(""), // serve /metrics on the main server for this example
		},
	})

	app.GET("/orders/{id}", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		reg := zhmetrics.SafeRegistry(zhmetrics.GetRegistry(r.Context()))
		zhmetrics.CounterInc(r.Context(), reg.Counter("orders_processed_total", "status").WithLabelValues("ok"))
		return zh.Render.JSON(w, http.StatusOK, map[string]string{"id": r.PathValue("id")})
	}))

	app.GET("/error", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		return errors.New("boom")
	}))

	return app
}
