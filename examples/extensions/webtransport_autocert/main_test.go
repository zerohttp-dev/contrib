package main

import (
	"net/http"
	"testing"

	"go.zerohttp.dev/zerohttp/v2/httpx"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func TestIndexPage(t *testing.T) {
	w := zhtest.Serve(newApp("example.com"), zhtest.NewRequest(http.MethodGet, "/").Build())
	zhtest.AssertWith(t, w).
		IsSuccess().
		HeaderContains(httpx.HeaderAltSvc, `h3=":443"`).
		BodyContains("WebTransport with AutoTLS")
}
