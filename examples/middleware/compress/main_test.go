package main

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"io"
	"net/http"
	"testing"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
	"go.zerohttp.dev/zerohttp/v2/httpx"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func decodeBody(t *testing.T, encoding string, data []byte) string {
	t.Helper()
	switch encoding {
	case "br":
		body, err := io.ReadAll(brotli.NewReader(bytes.NewReader(data)))
		if err != nil {
			t.Fatalf("read brotli body: %v", err)
		}
		return string(body)
	case "zstd":
		decoder, err := zstd.NewReader(bytes.NewReader(data))
		if err != nil {
			t.Fatalf("open zstd reader: %v", err)
		}
		defer decoder.Close()
		body, err := io.ReadAll(decoder)
		if err != nil {
			t.Fatalf("read zstd body: %v", err)
		}
		return string(body)
	case "gzip":
		reader, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			t.Fatalf("open gzip reader: %v", err)
		}
		defer func() { _ = reader.Close() }()
		body, err := io.ReadAll(reader)
		if err != nil {
			t.Fatalf("read gzip body: %v", err)
		}
		return string(body)
	case "deflate":
		reader, err := zlib.NewReader(bytes.NewReader(data))
		if err != nil {
			t.Fatalf("open zlib reader: %v", err)
		}
		defer func() { _ = reader.Close() }()
		body, err := io.ReadAll(reader)
		if err != nil {
			t.Fatalf("read deflate body: %v", err)
		}
		return string(body)
	default:
		t.Fatalf("unknown encoding %q", encoding)
		return ""
	}
}

func TestEncodings(t *testing.T) {
	for _, encoding := range []string{"br", "zstd", "gzip", "deflate"} {
		t.Run(encoding, func(t *testing.T) {
			w := zhtest.Serve(newApp(), zhtest.NewRequest(http.MethodGet, "/").
				WithHeader(httpx.HeaderAcceptEncoding, encoding).
				Build())
			zhtest.AssertWith(t, w).
				IsSuccess().
				Header(httpx.HeaderContentEncoding, encoding).
				HeaderContains(httpx.HeaderVary, httpx.HeaderAcceptEncoding)
			zhtest.AssertContains(t, decodeBody(t, encoding, w.Body.Bytes()), "Hello, Compressed World!")
		})
	}
}

func TestBrotliPreferred(t *testing.T) {
	w := zhtest.Serve(newApp(), zhtest.NewRequest(http.MethodGet, "/").
		WithHeader(httpx.HeaderAcceptEncoding, "gzip, br").
		Build())
	zhtest.AssertWith(t, w).
		IsSuccess().
		Header(httpx.HeaderContentEncoding, "br")
}

func TestIdentity(t *testing.T) {
	w := zhtest.Serve(newApp(), zhtest.NewRequest(http.MethodGet, "/").Build())
	zhtest.AssertWith(t, w).
		IsSuccess().
		HeaderNotExists(httpx.HeaderContentEncoding).
		BodyContains("Hello, Compressed World!")
}
