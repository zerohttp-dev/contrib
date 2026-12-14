package webtransport

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	wt "github.com/quic-go/webtransport-go"
	zh "go.zerohttp.dev/zerohttp/v2"
	zhttp3 "go.zerohttp.dev/zerohttp/v2/extensions/http3"
	"go.zerohttp.dev/zerohttp/v2/extensions/webtransport"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

// mockAutocertManager implements config.AutocertManager for testing
type mockAutocertManager struct {
	getCertificate func(*tls.ClientHelloInfo) (*tls.Certificate, error)
	hostnames      []string
}

func (m *mockAutocertManager) GetCertificate(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	if m.getCertificate != nil {
		return m.getCertificate(hello)
	}
	return nil, nil
}

func (m *mockAutocertManager) HTTPHandler(fallback http.Handler) http.Handler {
	return fallback
}

func (m *mockAutocertManager) Hostnames() []string {
	return m.hostnames
}

func newH3Server(addr string) *http3.Server {
	return &http3.Server{
		Addr: addr,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	}
}

func TestNew(t *testing.T) {
	h3Server := newH3Server(":8443")

	s := New(h3Server)

	zhtest.AssertNotNil(t, s)
	zhtest.AssertNotNil(t, s.Server)
	zhtest.AssertEqual(t, h3Server, s.H3)
}

func TestNew_NilH3Server(t *testing.T) {
	zhtest.AssertPanic(t, func() {
		New(nil)
	})
}

func TestListenAndServeTLS_EmptyPathsUsesTLSConfig(t *testing.T) {
	cert := newTestCertificate(t)
	addr := freeUDPAddr(t)
	h3Server := newH3Server(addr)
	h3Server.TLSConfig = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{"h3"},
		Certificates: []tls.Certificate{cert},
	}
	s := New(h3Server)

	done := make(chan error, 1)
	go func() { done <- s.ListenAndServeTLS("", "") }()

	client := newHTTP3Client(t)
	getUntilOK(t, client, "https://"+addr+"/")

	closeAndWait(t, s, done)
}

func TestListenAndServeTLS_MissingCertificateFiles(t *testing.T) {
	s := New(newH3Server(":0"))

	err := s.ListenAndServeTLS("does-not-exist.pem", "does-not-exist-key.pem")
	zhtest.AssertError(t, err)
	zhtest.AssertErrorContains(t, err, "no such file")
}

func TestEnsureH3ALPN(t *testing.T) {
	h3Server := newH3Server(":8443")
	s := New(h3Server)

	s.ensureH3ALPN()
	zhtest.AssertEqual(t, []string{http3.NextProtoH3}, h3Server.TLSConfig.NextProtos)

	h3Server.TLSConfig.NextProtos = []string{"custom"}
	s.ensureH3ALPN()
	zhtest.AssertEqual(t, []string{http3.NextProtoH3, "custom"}, h3Server.TLSConfig.NextProtos)

	// Repeated calls are idempotent.
	s.ensureH3ALPN()
	zhtest.AssertEqual(t, []string{http3.NextProtoH3, "custom"}, h3Server.TLSConfig.NextProtos)
}

func TestListenAndServeTLS_NegotiatesH3ALPN(t *testing.T) {
	certFile, keyFile := writeTestCertFiles(t)
	addr := freeUDPAddr(t)
	s := New(newH3Server(addr))

	done := make(chan error, 1)
	go func() { done <- s.ListenAndServeTLS(certFile, keyFile) }()

	// Wait until the server is reachable over HTTP/3.
	client := newHTTP3Client(t)
	getUntilOK(t, client, "https://"+addr+"/")

	// A client that offers h3 must negotiate h3. Without the ALPN token the
	// server completes the handshake with an empty negotiated protocol.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := quic.DialAddr(ctx, addr, &tls.Config{
		InsecureSkipVerify: true, //nolint:gosec // test client
		NextProtos:         []string{http3.NextProtoH3},
	}, &quic.Config{})
	if err != nil {
		t.Fatalf("QUIC dial: %v", err)
	}
	got := conn.ConnectionState().TLS.NegotiatedProtocol
	_ = conn.CloseWithError(0, "")
	zhtest.AssertEqual(t, http3.NextProtoH3, got)

	closeAndWait(t, s, done)
}

func TestServer_ImplementsInterfaces(t *testing.T) {
	h3Server := newH3Server(":8443")
	s := New(h3Server)

	// Verify Server implements the core webtransport.Server interface
	var _ webtransport.Server = s

	// Verify Server implements the core webtransport.ServerWithAutocert interface
	var _ webtransport.ServerWithAutocert = s
}

func TestClose_NotStarted(t *testing.T) {
	s := New(newH3Server(":0"))

	// Close before start is a no-op.
	zhtest.AssertNoError(t, s.Close())
}

func TestListenAndServeTLSWithAutocert_NoExistingTLSConfig(t *testing.T) {
	cert := newTestCertificate(t)
	addr := freeUDPAddr(t)
	s := New(newH3Server(addr))

	manager := &mockAutocertManager{
		getCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return &cert, nil },
		hostnames:      []string{"example.com"},
	}

	done := make(chan error, 1)
	go func() { done <- s.ListenAndServeTLSWithAutocert(manager) }()

	client := newHTTP3Client(t)
	getUntilOK(t, client, "https://"+addr+"/")

	closeAndWait(t, s, done)

	// The goroutine has returned, so reading the config is safe.
	zhtest.AssertNotNil(t, s.H3.TLSConfig)
	zhtest.AssertNotNil(t, s.H3.TLSConfig.GetCertificate)
	zhtest.AssertEqual(t, 1, len(s.H3.TLSConfig.NextProtos))
	zhtest.AssertEqual(t, "h3", s.H3.TLSConfig.NextProtos[0])
}

func TestListenAndServeTLSWithAutocert_WithExistingTLSConfig(t *testing.T) {
	cert := newTestCertificate(t)
	addr := freeUDPAddr(t)
	h3Server := newH3Server(addr)
	customCiphers := []uint16{tls.TLS_AES_256_GCM_SHA384}
	h3Server.TLSConfig = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{"h3"},
		CipherSuites: customCiphers,
		Certificates: []tls.Certificate{cert},
	}
	s := New(h3Server)

	manager := &mockAutocertManager{
		hostnames: []string{"example.com"},
	}

	done := make(chan error, 1)
	go func() { done <- s.ListenAndServeTLSWithAutocert(manager) }()

	client := newHTTP3Client(t)
	getUntilOK(t, client, "https://"+addr+"/")

	closeAndWait(t, s, done)

	// Verify the existing config is preserved and autocert settings were NOT
	// applied (the user's config takes precedence).
	zhtest.AssertEqual(t, tls.VersionTLS13, s.H3.TLSConfig.MinVersion)
	zhtest.AssertEqual(t, 1, len(s.H3.TLSConfig.CipherSuites))
	zhtest.AssertEqual(t, tls.TLS_AES_256_GCM_SHA384, s.H3.TLSConfig.CipherSuites[0])
	zhtest.AssertNil(t, s.H3.TLSConfig.GetCertificate)
}

func TestListenAndServeTLSWithAutocert_NilManager(t *testing.T) {
	s := New(newH3Server(":0"))

	zhtest.AssertPanicContains(t, func() {
		_ = s.ListenAndServeTLSWithAutocert(nil)
	}, "manager cannot be nil")
}

func TestServer_HTTP3Server(t *testing.T) {
	h3Server := newH3Server(":8443")
	s := New(h3Server)

	zhtest.AssertEqual(t, zhttp3.Server(h3Server), s.HTTP3Server())
}

func TestServer_EmbeddedServerAccess(t *testing.T) {
	h3Server := newH3Server(":8443")
	s := New(h3Server)

	// Test that we can access the H3 server
	zhtest.AssertEqual(t, ":8443", s.H3.Addr)
}

func TestServer_H3ServerReuse(t *testing.T) {
	// Verify that the same h3Server instance is used
	h3Server := newH3Server(":8443")

	s := New(h3Server)

	// Modify the original h3Server, changes should be visible
	h3Server.Addr = ":443"
	zhtest.AssertEqual(t, ":443", s.H3.Addr)
}

// writeTestCertFiles generates a self-signed certificate for 127.0.0.1 and
// writes it to temporary files. It returns the file paths.
func writeTestCertFiles(t *testing.T) (certFile, keyFile string) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	zhtest.AssertNoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	zhtest.AssertNoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	zhtest.AssertNoError(t, err)

	dir := t.TempDir()
	certFile = filepath.Join(dir, "test.crt")
	keyFile = filepath.Join(dir, "test.key")
	zhtest.AssertNoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: der,
	}), 0o600))
	zhtest.AssertNoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{
		Type:  "PRIVATE KEY",
		Bytes: keyDER,
	}), 0o600))

	return certFile, keyFile
}

// newTestCertificate returns a certificate generated by writeTestCertFiles.
func newTestCertificate(t *testing.T) tls.Certificate {
	certFile, keyFile := writeTestCertFiles(t)
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	zhtest.AssertNoError(t, err)
	return cert
}

// freeUDPAddr returns an available loopback UDP address.
func freeUDPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.ListenPacket("udp", "127.0.0.1:0")
	zhtest.AssertNoError(t, err)
	addr := ln.LocalAddr().String()
	zhtest.AssertNoError(t, ln.Close())
	return addr
}

// newHTTP3Client returns a client that talks HTTP/3 over QUIC.
func newHTTP3Client(t *testing.T) *http.Client {
	t.Helper()
	tr := &http3.Transport{
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: true, //nolint:gosec // test client
		},
	}
	t.Cleanup(func() { _ = tr.Close() })
	return &http.Client{Transport: tr}
}

// getUntilOK retries url until it responds 200, covering server startup.
func getUntilOK(t *testing.T, client *http.Client, url string) {
	t.Helper()
	var lastErr error
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			zhtest.AssertEqual(t, http.StatusOK, resp.StatusCode)
			_ = resp.Body.Close()
			return
		}
		lastErr = err
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("HTTP/3 request to %s failed: %v", url, lastErr)
}

// closeAndWait closes the server and waits for ListenAndServeTLS to return.
func closeAndWait(t *testing.T, s *Server, done <-chan error) {
	t.Helper()
	zhtest.AssertNoError(t, s.Close())

	select {
	case err := <-done:
		zhtest.AssertTrue(t, err == nil || errors.Is(err, http.ErrServerClosed) || errors.Is(err, context.Canceled))
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for ListenAndServeTLS to return")
	}
}

func TestNew_SetsDefaultHTTP3Limits(t *testing.T) {
	h3Server := &http3.Server{}
	s := New(h3Server)
	zhtest.AssertEqual(t, zh.DefaultReadHeaderTimeout, h3Server.ReadHeaderTimeout)
	zhtest.AssertEqual(t, zh.DefaultIdleTimeout, h3Server.IdleTimeout)
	zhtest.AssertEqual(t, zh.DefaultMaxHeaderBytes, h3Server.MaxHeaderBytes)

	s.SetLimits(2*time.Second, 3*time.Second, 4<<10)
	zhtest.AssertEqual(t, 2*time.Second, h3Server.ReadHeaderTimeout)
	zhtest.AssertEqual(t, 3*time.Second, h3Server.IdleTimeout)
	zhtest.AssertEqual(t, 4<<10, h3Server.MaxHeaderBytes)
}

func TestServer_TLSConfigAccessors(t *testing.T) {
	s := New(newH3Server(":8443"))
	zhtest.AssertNil(t, s.GetTLSConfig())

	cfg := &tls.Config{MinVersion: tls.VersionTLS13}
	s.SetTLSConfig(cfg)
	zhtest.AssertEqual(t, cfg, s.GetTLSConfig())
}

func TestServer_NilH3Guards(t *testing.T) {
	s := &Server{Server: &wt.Server{}}

	zhtest.AssertNil(t, s.GetTLSConfig())
	s.SetTLSConfig(&tls.Config{MinVersion: tls.VersionTLS13})
	s.SetLimits(time.Second, time.Second, 1024)
	s.ensureH3ALPN()

	zhtest.AssertNil(t, s.H3)
}
