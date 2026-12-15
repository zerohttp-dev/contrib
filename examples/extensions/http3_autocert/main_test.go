package main

import (
	"net/http"
	"testing"

	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func TestIndex(t *testing.T) {
	w := zhtest.Serve(newApp("example.com"), zhtest.NewRequest(http.MethodGet, "/").Build())
	zhtest.AssertWith(t, w).
		IsSuccess().
		Body("Hello over HTTP/3!\n")
}
