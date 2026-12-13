package brotli

import (
	"io"

	"github.com/andybalholm/brotli"
	"go.zerohttp.dev/zerohttp/v2/httpx"
	"go.zerohttp.dev/zerohttp/v2/middleware/compress"
)

// Encoder implements the core compression middleware's Encoder interface for
// Brotli. Brotli typically provides 20-26% better compression than gzip.
type Encoder struct{}

// Encode wraps w with Brotli compression at level. It returns nil when level
// is outside brotli.BestSpeed (0) to brotli.BestCompression (11), so the
// middleware panics at construction instead of silently using another level.
func (Encoder) Encode(w io.Writer, level int) io.Writer {
	if level < brotli.BestSpeed || level > brotli.BestCompression {
		return nil
	}
	return brotli.NewWriterLevel(w, level)
}

// Encoding returns the Content-Encoding header value for Brotli.
func (Encoder) Encoding() string {
	return httpx.ContentEncodingBrotli
}

// Provider implements the core compression middleware's Provider interface
// for Brotli. It honors the middleware's Config.Level.
type Provider struct{}

// GetEncoder returns an Encoder for the "br" encoding.
func (Provider) GetEncoder(encoding string) compress.Encoder {
	if encoding == httpx.ContentEncodingBrotli {
		return Encoder{}
	}
	return nil
}
