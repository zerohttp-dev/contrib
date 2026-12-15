package main

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func newTestApp(t *testing.T) http.Handler {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	app, cleanup := newApp(client)
	t.Cleanup(cleanup)
	return app
}

func TestPublish(t *testing.T) {
	w := zhtest.Serve(newTestApp(t), zhtest.NewRequest(http.MethodPost, "/publish?msg=hello").Build())
	zhtest.AssertWith(t, w).
		IsSuccess().
		Body("sent to 0 local subscribers\n")
}

func TestBroadcast(t *testing.T) {
	w := zhtest.Serve(newTestApp(t), zhtest.NewRequest(http.MethodPost, "/broadcast?msg=hello").Build())
	zhtest.AssertWith(t, w).
		IsSuccess().
		Body("sent to 0 local connections\n")
}

func TestBroadcastStream(t *testing.T) {
	app := newTestApp(t)
	server := httptest.NewServer(app)
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/events/all", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected status %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("unexpected content type %q", ct)
	}

	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		if strings.Contains(scanner.Text(), "connected to broadcast") {
			return
		}
	}
	if err := scanner.Err(); err != nil && ctx.Err() == nil {
		t.Fatalf("read stream: %v", err)
	}
	t.Fatal("did not receive the connected event")
}
