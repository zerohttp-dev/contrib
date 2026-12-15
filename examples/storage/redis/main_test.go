package main

import (
	"net/http"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.zerohttp.dev/zerohttp/v2/httpx"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func newTestApp(t *testing.T) (http.Handler, error) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return newApp(client)
}

func orderRequest(key, body string) *http.Request {
	return zhtest.NewRequest(http.MethodPost, "/orders").
		WithHeader(httpx.HeaderIdempotencyKey, key).
		WithJSON(map[string]string{"body": body}).
		Build()
}

func TestOrderReplay(t *testing.T) {
	app, err := newTestApp(t)
	if err != nil {
		t.Fatal(err)
	}

	first := zhtest.Serve(app, orderRequest("order-1", "first"))
	zhtest.AssertWith(t, first).
		Status(http.StatusCreated).
		HeaderNotExists(httpx.HeaderXIdempotencyReplay)

	second := zhtest.Serve(app, orderRequest("order-1", "first"))
	zhtest.AssertWith(t, second).
		Status(http.StatusCreated).
		Header(httpx.HeaderXIdempotencyReplay, "true")

	if first.Body.String() != second.Body.String() {
		t.Fatalf("expected replayed body, got %q then %q", first.Body.String(), second.Body.String())
	}
}

func TestOrderKeyReuseWithDifferentBody(t *testing.T) {
	app, err := newTestApp(t)
	if err != nil {
		t.Fatal(err)
	}

	first := zhtest.Serve(app, orderRequest("order-2", "first"))
	zhtest.AssertWith(t, first).Status(http.StatusCreated)

	second := zhtest.Serve(app, orderRequest("order-2", "different"))
	zhtest.AssertWith(t, second).
		Status(http.StatusUnprocessableEntity).
		ProblemDetailDetail("Idempotency-Key was reused with a different request body")
}
