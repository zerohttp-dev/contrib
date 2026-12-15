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

func TestPublicDataCached(t *testing.T) {
	app := newTestApp(t)

	first := zhtest.Serve(app, zhtest.NewRequest(http.MethodGet, "/api/public/data").Build())
	zhtest.AssertWith(t, first).
		IsSuccess().
		HeaderContains(httpx.HeaderCacheStatus, "fwd=miss").
		HeaderExists(httpx.HeaderETag).
		HeaderExists(httpx.HeaderLastModified)

	second := zhtest.Serve(app, zhtest.NewRequest(http.MethodGet, "/api/public/data").Build())
	zhtest.AssertWith(t, second).
		IsSuccess().
		HeaderContains(httpx.HeaderCacheStatus, "hit")

	if first.Body.String() != second.Body.String() {
		t.Fatalf("expected cached body, got %q then %q", first.Body.String(), second.Body.String())
	}
}

func TestETagRevalidation(t *testing.T) {
	app := newTestApp(t)

	first := zhtest.Serve(app, zhtest.NewRequest(http.MethodGet, "/api/public/data").Build())
	etag := first.Header().Get(httpx.HeaderETag)
	if etag == "" {
		t.Fatal("missing ETag")
	}

	second := zhtest.Serve(app, zhtest.NewRequest(http.MethodGet, "/api/public/data").
		WithHeader(httpx.HeaderIfNoneMatch, etag).
		Build())
	zhtest.AssertWith(t, second).Status(http.StatusNotModified)
}

func TestLiveEndpointNotCached(t *testing.T) {
	app := newTestApp(t)
	w := zhtest.Serve(app, zhtest.NewRequest(http.MethodGet, "/api/live").Build())
	zhtest.AssertWith(t, w).
		IsSuccess().
		HeaderNotExists(httpx.HeaderCacheStatus)
}
