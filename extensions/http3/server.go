// Package http3 provides an adapter for quic-go/http3 to work with zerohttp.
package http3

import (
	"context"
	"crypto/tls"
	"net/http"
	"time"

	"github.com/quic-go/quic-go/http3"
	zh "go.zerohttp.dev/zerohttp/v2"
	zautocert "go.zerohttp.dev/zerohttp/v2/extensions/autocert"
	zhttp3 "go.zerohttp.dev/zerohttp/v2/extensions/http3"
)

var (
	_ zhttp3.Server               = (*Server)(nil)
	_ zhttp3.ServerWithAutocert   = (*Server)(nil)
	_ zhttp3.ServerWithTLSConfig  = (*Server)(nil)
	_ zhttp3.ServerWithUnderlying = (*Server)(nil)
)

// ServerWithLimits is asserted with a local interface rather than
// zhttp3.ServerWithLimits so this module also builds against zerohttp releases
// from before that interface existed. zerohttp performs the same method check.
var _ interface {
	SetLimits(readHeaderTimeout, idleTimeout time.Duration, maxHeaderBytes int)
} = (*Server)(nil)

// Server wraps quic-go's http3.Server to implement zerohttp's Server interface.
type Server struct {
	*http3.Server
}

// New creates a new HTTP/3 server adapter.
//
// handler may be nil when it is set later through the embedded
// http3.Server's Handler field. That is the usual pattern when the handler is
// the zerohttp app, which does not exist until after the server is injected
// through Config.
func New(addr string, handler http.Handler) *Server {
	return &Server{
		Server: &http3.Server{
			Addr:              addr,
			Handler:           handler,
			ReadHeaderTimeout: zh.DefaultReadHeaderTimeout,
			IdleTimeout:       zh.DefaultIdleTimeout,
			MaxHeaderBytes:    zh.DefaultMaxHeaderBytes,
		},
	}
}

// SetLimits applies the HTTPS server's effective header and idle limits. It
// implements zerohttp's ServerWithLimits so HTTP/3 enforces the same bounds as
// TCP instead of holding stalled streams indefinitely.
func (s *Server) SetLimits(readHeaderTimeout, idleTimeout time.Duration, maxHeaderBytes int) {
	s.ReadHeaderTimeout = readHeaderTimeout
	s.IdleTimeout = idleTimeout
	s.MaxHeaderBytes = maxHeaderBytes
}

// UnderlyingServer returns the wrapped quic-go HTTP/3 server. zerohttp uses it
// to recognize a WebTransport server that runs on the same server.
func (s *Server) UnderlyingServer() zhttp3.Server {
	return s.Server
}

// ListenAndServeTLS starts the HTTP/3 server with the provided certificate and key.
//
// The certificate is loaded into the server's TLSConfig rather than served
// through quic-go's ListenAndServeTLS, which would build a fresh tls.Config and
// discard the TLS options zerohttp applied to it (versions, curves, client
// auth, ...). When no certificate files are given, the server is started with
// its existing TLSConfig, which must already contain a certificate source.
func (s *Server) ListenAndServeTLS(certFile, keyFile string) error {
	if certFile == "" && keyFile == "" {
		return s.ListenAndServe()
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return err
	}
	if s.TLSConfig == nil {
		s.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS13}
	}
	s.TLSConfig.Certificates = []tls.Certificate{cert}
	return s.ListenAndServe()
}

// Shutdown gracefully shuts down the HTTP/3 server.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.Server.Shutdown(ctx)
}

// Close immediately closes the HTTP/3 server.
func (s *Server) Close() error {
	return s.Server.Close()
}

// GetTLSConfig returns the HTTP/3 server's TLS config, or nil if it has none.
// It implements zerohttp's ServerWithTLSConfig so that TLS settings
// configured on zerohttp (versions, curves, session tickets) apply to HTTP/3
// as well as to HTTPS.
func (s *Server) GetTLSConfig() *tls.Config {
	return s.TLSConfig
}

// SetTLSConfig sets the HTTP/3 server's TLS config.
func (s *Server) SetTLSConfig(cfg *tls.Config) {
	s.TLSConfig = cfg
}

// ListenAndServeTLSWithAutocert starts the HTTP/3 server with automatic
// certificate management using the provided autocert manager.
// If s.TLSConfig is already set, it will be used as-is (caller is
// responsible for configuring GetCertificate and NextProtos).
// If not set, a TLSConfig with autocert settings will be created.
func (s *Server) ListenAndServeTLSWithAutocert(manager zautocert.Manager) error {
	if manager == nil {
		panic("http3: manager cannot be nil")
	}
	if s.TLSConfig == nil {
		s.TLSConfig = &tls.Config{
			GetCertificate: manager.GetCertificate,
			NextProtos:     []string{"h3"},
		}
	}
	return s.ListenAndServe()
}

// NewWithAutocert creates a new HTTP/3 server pre-configured for autocert.
// It panics when manager is nil.
//
// Example:
//
//	mgr := autocert.New(autocert.DirCache("/var/cache/certs"), []string{"example.com"})
//	h3 := http3.NewWithAutocert(":443", nil, mgr)
//	app := zerohttp.New(zerohttp.Config{
//	    TLS: zerohttp.TLSConfig{Addr: ":443"},
//	    Extensions: zerohttp.ExtensionsConfig{
//	        AutocertManager: mgr,
//	        HTTP3Server:     h3,
//	    },
//	})
//	h3.Handler = app
//	app.Start(ctx)
func NewWithAutocert(addr string, handler http.Handler, manager zautocert.Manager) *Server {
	if manager == nil {
		panic("http3: manager cannot be nil")
	}
	s := New(addr, handler)
	s.TLSConfig = &tls.Config{
		GetCertificate: manager.GetCertificate,
		NextProtos:     []string{"h3"},
	}
	return s
}
