package main

import (
	"net/http"
	"testing"

	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func TestIndex(t *testing.T) {
	w := zhtest.Serve(newApp(), zhtest.NewRequest(http.MethodGet, "/").Build())
	zhtest.AssertWith(t, w).
		IsSuccess().
		JSONPathEqual("message", "Hello, Auto TLS World!").
		JSONPathEqual("tls", false).
		JSONPathEqual("host", "example.com")
}
