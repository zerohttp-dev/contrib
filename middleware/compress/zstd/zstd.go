package zstd

import (
	"io"

	"github.com/klauspost/compress/zstd"
	"go.zerohttp.dev/zerohttp/v2/httpx"
	"go.zerohttp.dev/zerohttp/v2/middleware/compress"
)

// Zstd levels range from 1 (fastest) to 22 (best compression), matching the
// zstd command-line levels. EncoderLevelFromZstd maps each level to the
// closest encoder preset.
const (
	minLevel = 1
	maxLevel = 22
)

// Encoder implements the core compression middleware's Encoder interface for
// Zstd. Zstd provides excellent compression ratios with very fast
// decompression.
type Encoder struct{}

// newZstdWriter creates the encoder. It is a variable so tests can exercise
// the construction failure path, which valid levels cannot trigger.
var newZstdWriter = zstd.NewWriter

// Encode wraps w with Zstd compression at level. It returns nil when level is
// outside 1-22 or the encoder cannot be created, so the middleware panics at
// construction instead of silently using another level.
func (Encoder) Encode(w io.Writer, level int) io.Writer {
	if level < minLevel || level > maxLevel {
		return nil
	}
	encoder, err := newZstdWriter(w, zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(level)))
	if err != nil {
		return nil
	}
	return encoder
}

// Encoding returns the Content-Encoding header value for Zstd.
func (Encoder) Encoding() string {
	return httpx.ContentEncodingZstd
}

// Provider implements the core compression middleware's Provider interface
// for Zstd. It honors the middleware's Config.Level.
type Provider struct{}

// GetEncoder returns an Encoder for the "zstd" encoding.
func (Provider) GetEncoder(encoding string) compress.Encoder {
	if encoding == httpx.ContentEncodingZstd {
		return Encoder{}
	}
	return nil
}
