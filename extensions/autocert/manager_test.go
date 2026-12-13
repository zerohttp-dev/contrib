package autocert

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.zerohttp.dev/zerohttp/v2/zhtest"
	"golang.org/x/crypto/acme/autocert"
)

// mockCache implements autocert.Cache for testing
type mockCache struct {
	data map[string][]byte
}

func newMockCache() *mockCache {
	return &mockCache{data: make(map[string][]byte)}
}

func (m *mockCache) Get(ctx context.Context, key string) ([]byte, error) {
	if v, ok := m.data[key]; ok {
		return v, nil
	}
	return nil, autocert.ErrCacheMiss
}

func (m *mockCache) Put(ctx context.Context, key string, data []byte) error {
	m.data[key] = data
	return nil
}

func (m *mockCache) Delete(ctx context.Context, key string) error {
	delete(m.data, key)
	return nil
}

func TestNew(t *testing.T) {
	cache := newMockCache()
	hostnames := []string{"example.com", "www.example.com"}

	m := New(cache, hostnames)

	zhtest.AssertNotNil(t, m)
	zhtest.AssertNotNil(t, m.manager)
	zhtest.AssertEqual(t, len(hostnames), len(m.hostnames))

	for i, h := range hostnames {
		zhtest.AssertEqual(t, h, m.hostnames[i])
	}
}

func TestNew_EmptyHostnames(t *testing.T) {
	zhtest.AssertPanicContains(t, func() {
		New(newMockCache(), []string{})
	}, "hostnames cannot be empty")
}

func TestNew_EmptyHostnameEntry(t *testing.T) {
	zhtest.AssertPanicContains(t, func() {
		New(newMockCache(), []string{"example.com", " "})
	}, "empty hostname")
}

func TestNew_NilCache(t *testing.T) {
	zhtest.AssertPanicContains(t, func() {
		New(nil, []string{"example.com"})
	}, "cache cannot be nil")
}

func TestNew_CopiesHostnames(t *testing.T) {
	hostnames := []string{"example.com"}
	m := New(newMockCache(), hostnames)

	hostnames[0] = "changed.com"

	zhtest.AssertEqual(t, "example.com", m.Hostnames()[0])
}

func TestHostnames(t *testing.T) {
	cache := newMockCache()
	hostnames := []string{"example.com", "sub.example.com"}

	m := New(cache, hostnames)
	got := m.Hostnames()

	zhtest.AssertEqual(t, len(hostnames), len(got))

	for i, h := range hostnames {
		zhtest.AssertEqual(t, h, got[i])
	}
}

func TestHostnames_ReturnsCopy(t *testing.T) {
	cache := newMockCache()
	hostnames := []string{"example.com"}

	m := New(cache, hostnames)
	got := m.Hostnames()

	// Modify returned slice
	got[0] = "modified.com"

	// Original should be unchanged
	zhtest.AssertEqual(t, "example.com", m.hostnames[0])
}

func TestHTTPHandler(t *testing.T) {
	cache := newMockCache()
	m := New(cache, []string{"example.com"})

	fallbackCalled := false
	fallback := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallbackCalled = true
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("fallback"))
	})

	handler := m.HTTPHandler(fallback)

	// Test that handler is returned
	zhtest.AssertNotNil(t, handler)

	// Test request (not an ACME challenge, should hit fallback)
	req := httptest.NewRequest(http.MethodGet, "/not-acme", nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	zhtest.AssertTrue(t, fallbackCalled)
}

func TestGetCertificate(t *testing.T) {
	cache := newMockCache()
	m := New(cache, []string{"example.com"})

	// Test with a client hello for a non-configured hostname
	// This will fail since we don't have a real ACME setup, but it tests the delegation
	hello := &tls.ClientHelloInfo{
		ServerName: "other.com",
	}

	// Expect this to fail since the hostname is not whitelisted
	_, err := m.GetCertificate(hello)
	zhtest.AssertError(t, err)
}

func TestManager_ImplementsInterface(t *testing.T) {
	cache := newMockCache()
	m := New(cache, []string{"example.com"})

	// Verify the manager implements config.AutocertManager
	var _ interface {
		GetCertificate(hello *tls.ClientHelloInfo) (*tls.Certificate, error)
		HTTPHandler(fallback http.Handler) http.Handler
		Hostnames() []string
	} = m
}
