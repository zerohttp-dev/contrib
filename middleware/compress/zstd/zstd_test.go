package zstd

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/klauspost/compress/zstd"
	"go.zerohttp.dev/zerohttp/v2/httpx"
	zcompress "go.zerohttp.dev/zerohttp/v2/middleware/compress"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

var testPayload = bytes.Repeat([]byte("zerohttp zstd compression level test; "), 4096)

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
		for _, level := range []int{minLevel, 6, maxLevel} {
			out := encode(t, level)
			zhtest.AssertGreater(t, len(out), 0)
			zhtest.AssertLess(t, len(out), len(testPayload))
		}
	})

	t.Run("honors level", func(t *testing.T) {
		fast := encode(t, minLevel)
		best := encode(t, maxLevel)
		zhtest.AssertLess(t, len(best), len(fast))
	})

	t.Run("rejects invalid levels", func(t *testing.T) {
		for _, level := range []int{minLevel - 1, maxLevel + 1} {
			zhtest.AssertNil(t, Encoder{}.Encode(io.Discard, level))
		}
	})
}

func TestEncoder_EncodeConstructionFailure(t *testing.T) {
	original := newZstdWriter
	newZstdWriter = func(io.Writer, ...zstd.EOption) (*zstd.Encoder, error) {
		return nil, errors.New("encoder unavailable")
	}
	t.Cleanup(func() { newZstdWriter = original })

	zhtest.AssertNil(t, Encoder{}.Encode(io.Discard, minLevel))
}

func TestEncoder_RoundTrip(t *testing.T) {
	out := encode(t, 6)
	decoder, err := zstd.NewReader(bytes.NewReader(out))
	zhtest.AssertNoError(t, err)
	defer decoder.Close()
	got, err := io.ReadAll(decoder)
	zhtest.AssertNoError(t, err)
	zhtest.AssertEqual(t, testPayload, got)
}

func TestEncoder_Resettable(t *testing.T) {
	w := Encoder{}.Encode(io.Discard, 6)
	_, ok := w.(interface{ Reset(io.Writer) })
	zhtest.AssertTrue(t, ok)
}

func TestEncoder_Encoding(t *testing.T) {
	zhtest.AssertEqual(t, "zstd", Encoder{}.Encoding())
}

func TestProvider_GetEncoder(t *testing.T) {
	provider := Provider{}
	encoder := provider.GetEncoder("zstd")
	zhtest.AssertNotNil(t, encoder)
	zhtest.AssertEqual(t, "zstd", encoder.Encoding())

	zhtest.AssertNil(t, provider.GetEncoder("gzip"))
	zhtest.AssertNil(t, provider.GetEncoder("br"))
	zhtest.AssertNil(t, provider.GetEncoder("deflate"))
}

func TestProvider_UsesConfigLevel(t *testing.T) {
	middleware := zcompress.New(zcompress.Config{
		Level:      maxLevel,
		Algorithms: []zcompress.Algorithm{httpx.ContentEncodingZstd},
		Providers:  []zcompress.Provider{Provider{}},
	})
	zhtest.AssertNotNil(t, middleware)
}

func TestProvider_InvalidLevelPanics(t *testing.T) {
	zhtest.AssertPanicContains(t, func() {
		zcompress.New(zcompress.Config{
			Level:      maxLevel + 1,
			Algorithms: []zcompress.Algorithm{httpx.ContentEncodingZstd},
			Providers:  []zcompress.Provider{Provider{}},
		})
	}, "rejected compression level")
}
