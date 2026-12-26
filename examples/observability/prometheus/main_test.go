package main

import (
	"net/http"
	"strings"
	"testing"

	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func TestPrometheusExample(t *testing.T) {
	app := newApp()

	w := zhtest.Serve(app, zhtest.NewRequest(http.MethodGet, "/orders/42").Build())
	zhtest.AssertWith(t, w).IsSuccess().JSONPathEqual("id", "42")

	w = zhtest.Serve(app, zhtest.NewRequest(http.MethodGet, "/error").Build())
	zhtest.AssertWith(t, w).Status(http.StatusInternalServerError)

	w = zhtest.Serve(app, zhtest.NewRequest(http.MethodGet, "/metrics").Build())
	zhtest.AssertWith(t, w).IsSuccess()
	body := w.Body.String()
	for _, want := range []string{
		`http_requests_total{method="GET",path="/orders/{id}",status="200"} 1`,
		`http_requests_total{method="GET",path="/error",status="500"} 1`,
		`orders_processed_total{status="ok"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics body missing %q:\n%s", want, body)
		}
	}
}
