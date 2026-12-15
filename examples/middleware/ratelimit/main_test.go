package main

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func newTestApp(t *testing.T) http.Handler {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return newApp(client)
}

func TestRateLimitHeaders(t *testing.T) {
	w := zhtest.Serve(newTestApp(t), zhtest.NewRequest(http.MethodGet, "/").Build())
	zhtest.AssertWith(t, w).IsSuccess()

	var body struct {
		Limit     string `json:"limit"`
		Remaining string `json:"remaining"`
		Reset     string `json:"reset"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Limit != "10" {
		t.Fatalf("expected limit 10, got %q", body.Limit)
	}
	if body.Remaining != "9" {
		t.Fatalf("expected remaining 9, got %q", body.Remaining)
	}
	if body.Reset == "" {
		t.Fatal("expected non-empty reset")
	}
}

func TestRateLimitExceeded(t *testing.T) {
	app := newTestApp(t)

	limited := false
	for range 20 {
		w := zhtest.Serve(app, zhtest.NewRequest(http.MethodGet, "/").Build())
		if w.Code == http.StatusTooManyRequests {
			zhtest.AssertWith(t, w).
				IsProblemDetail().
				ProblemDetailDetail("Rate limit exceeded")
			limited = true
			break
		}
		zhtest.AssertWith(t, w).IsSuccess()
	}
	if !limited {
		t.Fatal("expected rate limit to be exceeded")
	}
}
