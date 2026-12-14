package http3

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

	"github.com/quic-go/quic-go/http3"
	zh "go.zerohttp.dev/zerohttp/v2"
	zhttp3 "go.zerohttp.dev/zerohttp/v2/extensions/http3"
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

func TestNew(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	s := New(":8443", handler)

	zhtest.AssertNotNil(t, s)
	zhtest.AssertNotNil(t, s.Server)
	zhtest.AssertEqual(t, ":8443", s.Addr)
	zhtest.AssertNotNil(t, s.Handler)
}

func TestNew_NilHandler(t *testing.T) {
	s := New(":8443", nil)

	zhtest.AssertNotNil(t, s)
	zhtest.AssertNil(t, s.Handler)
}

func TestListenAndServeTLS_HandshakeAndShutdown(t *testing.T) {
	certFile, keyFile := writeTestCertFiles(t)
	addr := freeUDPAddr(t)

	s := New(addr, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	done := make(chan error, 1)
	go func() { done <- s.ListenAndServeTLS(certFile, keyFile) }()

	client := newHTTP3Client(t)
	getUntilOK(t, client, "https://"+addr+"/")

	shutdownAndWait(t, s, done)
}

func TestListenAndServeTLS_EmptyPathsUsesTLSConfig(t *testing.T) {
	certFile, keyFile := writeTestCertFiles(t)
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	zhtest.AssertNoError(t, err)
	addr := freeUDPAddr(t)

	s := New(addr, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	s.TLSConfig = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
	}

	done := make(chan error, 1)
	go func() { done <- s.ListenAndServeTLS("", "") }()

	client := newHTTP3Client(t)
	getUntilOK(t, client, "https://"+addr+"/")

	shutdownAndWait(t, s, done)
}

func TestListenAndServeTLS_MissingCertificateFiles(t *testing.T) {
	s := New(":0", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))

	err := s.ListenAndServeTLS("does-not-exist.pem", "does-not-exist-key.pem")
	zhtest.AssertError(t, err)
	zhtest.AssertErrorContains(t, err, "no such file")
}

func TestServer_ImplementsInterfaces(t *testing.T) {
	s := New(":8443", nil)

	// Verify Server implements the core http3.Server interface
	var _ zhttp3.Server = s

	// Verify Server implements the core http3.ServerWithAutocert interface
	var _ zhttp3.ServerWithAutocert = s
}

func TestShutdown_NotStarted(t *testing.T) {
	s := New(":0", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	// Shutdown before start is a no-op.
	zhtest.AssertNoError(t, s.Shutdown(ctx))
}

func TestClose_NotStarted(t *testing.T) {
	s := New(":0", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))

	// Close before start is a no-op.
	zhtest.AssertNoError(t, s.Close())
}

func TestListenAndServeTLSWithAutocert_NoExistingTLSConfig(t *testing.T) {
	cert := newTestCertificate(t)
	addr := freeUDPAddr(t)
	s := New(addr, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	manager := &mockAutocertManager{
		getCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return &cert, nil },
		hostnames:      []string{"example.com"},
	}

	done := make(chan error, 1)
	go func() { done <- s.ListenAndServeTLSWithAutocert(manager) }()

	client := newHTTP3Client(t)
	getUntilOK(t, client, "https://"+addr+"/")

	shutdownAndWait(t, s, done)

	// The goroutine has returned, so reading the config is safe.
	zhtest.AssertNotNil(t, s.TLSConfig)
	zhtest.AssertNotNil(t, s.TLSConfig.GetCertificate)
	zhtest.AssertEqual(t, 1, len(s.TLSConfig.NextProtos))
	zhtest.AssertEqual(t, "h3", s.TLSConfig.NextProtos[0])
}

func TestListenAndServeTLSWithAutocert_WithExistingTLSConfig(t *testing.T) {
	cert := newTestCertificate(t)
	addr := freeUDPAddr(t)
	s := New(addr, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// Pre-set a custom TLSConfig that already has a certificate source.
	customCiphers := []uint16{tls.TLS_AES_256_GCM_SHA384}
	s.TLSConfig = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		CipherSuites: customCiphers,
		Certificates: []tls.Certificate{cert},
	}

	manager := &mockAutocertManager{
		hostnames: []string{"example.com"},
	}

	done := make(chan error, 1)
	go func() { done <- s.ListenAndServeTLSWithAutocert(manager) }()

	client := newHTTP3Client(t)
	getUntilOK(t, client, "https://"+addr+"/")

	shutdownAndWait(t, s, done)

	// Verify the existing config is preserved and autocert settings were NOT
	// applied (the user's config takes precedence).
	zhtest.AssertEqual(t, tls.VersionTLS13, s.TLSConfig.MinVersion)
	zhtest.AssertEqual(t, 1, len(s.TLSConfig.CipherSuites))
	zhtest.AssertEqual(t, tls.TLS_AES_256_GCM_SHA384, s.TLSConfig.CipherSuites[0])
	zhtest.AssertNil(t, s.TLSConfig.GetCertificate)
}

func TestNewWithAutocert_NilManager(t *testing.T) {
	zhtest.AssertPanicContains(t, func() {
		NewWithAutocert(":443", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}), nil)
	}, "manager cannot be nil")
}

func TestListenAndServeTLSWithAutocert_NilManager(t *testing.T) {
	s := New(":0", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))

	zhtest.AssertPanicContains(t, func() {
		_ = s.ListenAndServeTLSWithAutocert(nil)
	}, "manager cannot be nil")
}

func TestServer_UnderlyingServer(t *testing.T) {
	s := New(":8443", nil)

	zhtest.AssertEqual(t, zhttp3.Server(s.Server), s.UnderlyingServer())
}

func TestNewWithAutocert(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})
	manager := &mockAutocertManager{
		hostnames: []string{"example.com"},
	}

	s := NewWithAutocert(":443", handler, manager)

	zhtest.AssertNotNil(t, s)
	zhtest.AssertNotNil(t, s.TLSConfig)
	zhtest.AssertNotNil(t, s.TLSConfig.GetCertificate)
	zhtest.AssertEqual(t, 1, len(s.TLSConfig.NextProtos))
	zhtest.AssertEqual(t, "h3", s.TLSConfig.NextProtos[0])
}

func TestServer_EmbeddedServerAccess(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})
	s := New(":8443", handler)

	// Test that we can access embedded http3.Server fields
	zhtest.AssertEqual(t, ":8443", s.Addr)

	// Modify embedded server
	s.Addr = ":443"
	zhtest.AssertEqual(t, ":443", s.Addr)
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

// shutdownAndWait shuts the server down and waits for ListenAndServeTLS to
// return.
func shutdownAndWait(t *testing.T, s *Server, done <-chan error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	zhtest.AssertNoError(t, s.Shutdown(ctx))

	select {
	case err := <-done:
		zhtest.AssertTrue(t, err == nil || errors.Is(err, http.ErrServerClosed))
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for ListenAndServeTLS to return")
	}
}

func TestNew_SetsDefaultLimits(t *testing.T) {
	s := New(":443", nil)
	zhtest.AssertEqual(t, zh.DefaultReadHeaderTimeout, s.ReadHeaderTimeout)
	zhtest.AssertEqual(t, zh.DefaultIdleTimeout, s.IdleTimeout)
	zhtest.AssertEqual(t, zh.DefaultMaxHeaderBytes, s.MaxHeaderBytes)
}

func TestSetLimits(t *testing.T) {
	s := New(":443", nil)
	s.SetLimits(2*time.Second, 3*time.Second, 4<<10)
	zhtest.AssertEqual(t, 2*time.Second, s.ReadHeaderTimeout)
	zhtest.AssertEqual(t, 3*time.Second, s.IdleTimeout)
	zhtest.AssertEqual(t, 4<<10, s.MaxHeaderBytes)
}
