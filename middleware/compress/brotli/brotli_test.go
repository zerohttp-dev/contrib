package brotli

import (
	"bytes"
	"io"
	"testing"

	"github.com/andybalholm/brotli"
	"go.zerohttp.dev/zerohttp/v2/httpx"
	zcompress "go.zerohttp.dev/zerohttp/v2/middleware/compress"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

var testPayload = bytes.Repeat([]byte("zerohttp brotli compression level test; "), 4096)

func encode(t *testing.T, level int) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := Encoder{}.Encode(&buf, level)
	zhtest.AssertNotNil(t, w)
	_, err := w.Write(testPayload)
	zhtest.AssertNoError(t, err)
	closer, ok := w.(io.Closer)
	zhtest.AssertTrue(t, ok)
	zhtest.AssertNoError(t, closer.Close())
	return buf.Bytes()
}

func TestEncoder_Encode(t *testing.T) {
	t.Run("valid levels", func(t *testing.T) {
		for _, level := range []int{brotli.BestSpeed, brotli.DefaultCompression, brotli.BestCompression} {
			out := encode(t, level)
			zhtest.AssertGreater(t, len(out), 0)
			zhtest.AssertLess(t, len(out), len(testPayload))
		}
	})

	t.Run("honors level", func(t *testing.T) {
		fast := encode(t, brotli.BestSpeed)
		best := encode(t, brotli.BestCompression)
		zhtest.AssertLess(t, len(best), len(fast))
	})

	t.Run("rejects invalid levels", func(t *testing.T) {
		for _, level := range []int{-1, brotli.BestCompression + 1} {
			zhtest.AssertNil(t, Encoder{}.Encode(io.Discard, level))
		}
	})
}

func TestEncoder_RoundTrip(t *testing.T) {
	out := encode(t, brotli.DefaultCompression)
	got, err := io.ReadAll(brotli.NewReader(bytes.NewReader(out)))
	zhtest.AssertNoError(t, err)
	zhtest.AssertEqual(t, testPayload, got)
}

func TestEncoder_Resettable(t *testing.T) {
	w := Encoder{}.Encode(io.Discard, brotli.DefaultCompression)
	_, ok := w.(interface{ Reset(io.Writer) })
	zhtest.AssertTrue(t, ok)
}

func TestEncoder_Encoding(t *testing.T) {
	zhtest.AssertEqual(t, "br", Encoder{}.Encoding())
}

func TestProvider_GetEncoder(t *testing.T) {
	provider := Provider{}
	encoder := provider.GetEncoder("br")
	zhtest.AssertNotNil(t, encoder)
	zhtest.AssertEqual(t, "br", encoder.Encoding())

	zhtest.AssertNil(t, provider.GetEncoder("gzip"))
	zhtest.AssertNil(t, provider.GetEncoder("zstd"))
	zhtest.AssertNil(t, provider.GetEncoder("deflate"))
}

func TestProvider_UsesConfigLevel(t *testing.T) {
	middleware := zcompress.New(zcompress.Config{
		Level:      brotli.BestCompression,
		Algorithms: []zcompress.Algorithm{httpx.ContentEncodingBrotli},
		Providers:  []zcompress.Provider{Provider{}},
	})
	zhtest.AssertNotNil(t, middleware)
}

func TestProvider_InvalidLevelPanics(t *testing.T) {
	zhtest.AssertPanicContains(t, func() {
		zcompress.New(zcompress.Config{
			Level:      brotli.BestCompression + 1,
			Algorithms: []zcompress.Algorithm{httpx.ContentEncodingBrotli},
			Providers:  []zcompress.Provider{Provider{}},
		})
	}, "rejected compression level")
}
