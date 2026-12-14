// Package webtransport provides an adapter for quic-go/webtransport-go to work with zerohttp.
package webtransport

import (
	"crypto/tls"
	"slices"
	"time"

	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
	zh "go.zerohttp.dev/zerohttp/v2"
	zautocert "go.zerohttp.dev/zerohttp/v2/extensions/autocert"
	zhttp3 "go.zerohttp.dev/zerohttp/v2/extensions/http3"
	zwebtransport "go.zerohttp.dev/zerohttp/v2/extensions/webtransport"
)

var (
	_ zwebtransport.Server              = (*Server)(nil)
	_ zwebtransport.ServerWithAutocert  = (*Server)(nil)
	_ zwebtransport.ServerWithTLSConfig = (*Server)(nil)
	_ zwebtransport.ServerWithHTTP3     = (*Server)(nil)
)

// Server wraps webtransport.Server to implement zerohttp's Server interface.
type Server struct {
	*webtransport.Server
}

// New creates a new WebTransport server adapter.
// The h3Server parameter must not be nil. The h3Server's Handler
// should already be configured with the application handler.
func New(h3Server *http3.Server) *Server {
	if h3Server == nil {
		panic("webtransport: h3Server cannot be nil")
	}
	if h3Server.ReadHeaderTimeout <= 0 {
		h3Server.ReadHeaderTimeout = zh.DefaultReadHeaderTimeout
	}
	if h3Server.IdleTimeout <= 0 {
		h3Server.IdleTimeout = zh.DefaultIdleTimeout
	}
	if h3Server.MaxHeaderBytes <= 0 {
		h3Server.MaxHeaderBytes = zh.DefaultMaxHeaderBytes
	}
	return &Server{
		Server: &webtransport.Server{
			H3: h3Server,
		},
	}
}

// SetLimits applies the HTTPS server's effective header and idle limits to the
// underlying HTTP/3 server, so WebTransport enforces the same bounds as TCP.
func (s *Server) SetLimits(readHeaderTimeout, idleTimeout time.Duration, maxHeaderBytes int) {
	if s.H3 == nil {
		return
	}
	s.H3.ReadHeaderTimeout = readHeaderTimeout
	s.H3.IdleTimeout = idleTimeout
	s.H3.MaxHeaderBytes = maxHeaderBytes
}

// ListenAndServe starts the WebTransport server using its existing TLS
// config. The config's NextProtos is set to the HTTP/3 ALPN token when it does
// not already contain it, so a client that offers no ALPN cannot complete the
// handshake.
func (s *Server) ListenAndServe() error {
	s.ensureH3ALPN()
	return s.Server.ListenAndServe()
}

// ListenAndServeTLS starts the WebTransport server with the provided certificate and key.
//
// When no certificate files are given, the server is started with its existing
// TLSConfig, which must already contain a certificate source. In both cases the
// HTTP/3 ALPN token is added to the TLS config, because webtransport-go builds
// an empty config otherwise and would accept a client that offers no ALPN.
func (s *Server) ListenAndServeTLS(certFile, keyFile string) error {
	if certFile == "" && keyFile == "" {
		return s.ListenAndServe()
	}
	s.ensureH3ALPN()
	return s.Server.ListenAndServeTLS(certFile, keyFile)
}

// ensureH3ALPN adds the HTTP/3 ALPN token to the server's TLS config. An empty
// NextProtos list accepts a client that offers no application protocol.
func (s *Server) ensureH3ALPN() {
	if s.H3 == nil {
		return
	}
	if s.H3.TLSConfig == nil {
		s.H3.TLSConfig = &tls.Config{NextProtos: []string{http3.NextProtoH3}}
		return
	}
	if slices.Contains(s.H3.TLSConfig.NextProtos, http3.NextProtoH3) {
		return
	}
	s.H3.TLSConfig.NextProtos = append(
		[]string{http3.NextProtoH3},
		s.H3.TLSConfig.NextProtos...,
	)
}

// Close stops the WebTransport server, terminates open sessions, and closes
// the underlying HTTP/3 server. webtransport-go has no graceful shutdown.
func (s *Server) Close() error {
	return s.Server.Close()
}

// HTTP3Server returns the HTTP/3 server the WebTransport server runs on.
// zerohttp uses it to recognize an HTTP/3 server shared with the HTTP/3
// extension and start it once.
func (s *Server) HTTP3Server() zhttp3.Server {
	return s.H3
}

// GetTLSConfig returns the WebTransport server's TLS config, or nil if it has
// none. It implements zerohttp's ServerWithTLSConfig so that TLS settings
// configured on zerohttp (versions, curves, session tickets) apply to
// WebTransport as well as to HTTPS.
func (s *Server) GetTLSConfig() *tls.Config {
	if s.H3 == nil {
		return nil
	}
	return s.H3.TLSConfig
}

// SetTLSConfig sets the WebTransport server's TLS config.
func (s *Server) SetTLSConfig(cfg *tls.Config) {
	if s.H3 == nil {
		return
	}
	s.H3.TLSConfig = cfg
}

// ListenAndServeTLSWithAutocert starts the WebTransport server with automatic
// certificate management using the provided autocert manager.
// If s.H3.TLSConfig is already set, it will be used as-is (caller is
// responsible for configuring GetCertificate and NextProtos).
// If not set, a TLSConfig with autocert settings will be created.
func (s *Server) ListenAndServeTLSWithAutocert(manager zautocert.Manager) error {
	if manager == nil {
		panic("webtransport: manager cannot be nil")
	}
	if s.H3.TLSConfig == nil {
		s.H3.TLSConfig = &tls.Config{
			GetCertificate: manager.GetCertificate,
			NextProtos:     []string{http3.NextProtoH3},
		}
	}
	return s.ListenAndServe()
}
