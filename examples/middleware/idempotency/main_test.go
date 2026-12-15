package main

import (
	"net/http"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.zerohttp.dev/zerohttp/v2/httpx"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func newTestApp(t *testing.T) http.Handler {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return newApp(client)
}

func paymentRequest(key, body string) *http.Request {
	return zhtest.NewRequest(http.MethodPost, "/payments").
		WithHeader(httpx.HeaderIdempotencyKey, key).
		WithJSON(map[string]string{"body": body}).
		Build()
}

func TestPaymentReplay(t *testing.T) {
	app := newTestApp(t)

	first := zhtest.Serve(app, paymentRequest("pay-1", "first"))
	zhtest.AssertWith(t, first).
		Status(http.StatusCreated).
		HeaderNotExists(httpx.HeaderXIdempotencyReplay)

	second := zhtest.Serve(app, paymentRequest("pay-1", "first"))
	zhtest.AssertWith(t, second).
		Status(http.StatusCreated).
		Header(httpx.HeaderXIdempotencyReplay, "true")

	if first.Body.String() != second.Body.String() {
		t.Fatalf("expected replayed body, got %q then %q", first.Body.String(), second.Body.String())
	}
}

func TestKeyReuseWithDifferentBody(t *testing.T) {
	app := newTestApp(t)

	first := zhtest.Serve(app, paymentRequest("pay-2", "first"))
	zhtest.AssertWith(t, first).Status(http.StatusCreated)

	second := zhtest.Serve(app, paymentRequest("pay-2", "different"))
	zhtest.AssertWith(t, second).
		Status(http.StatusUnprocessableEntity).
		IsProblemDetail().
		ProblemDetailDetail("Idempotency-Key was reused with a different request body")
}
