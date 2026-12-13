// Package autocert provides an adapter for golang.org/x/crypto/acme/autocert
// to work with zerohttp.
package autocert

import (
	"crypto/tls"
	"net/http"
	"slices"
	"strings"

	zautocert "go.zerohttp.dev/zerohttp/v2/extensions/autocert"
	"golang.org/x/crypto/acme/autocert"
)

var _ zautocert.Manager = (*Manager)(nil)

// Manager wraps autocert.Manager to implement zerohttp's AutocertManager
// interface. The underlying manager is private so its cache and host policy
// cannot be replaced after construction.
type Manager struct {
	manager   *autocert.Manager
	hostnames []string
}

// New creates a new autocert manager adapter.
//
// It panics when cache is nil or hostnames is empty. Without a cache autocert
// cannot persist certificates across restarts and re-issues them on every
// start, which can hit the certificate authority's duplicate-certificate rate
// limit. An empty host whitelist rejects every hostname.
func New(cache autocert.Cache, hostnames []string) *Manager {
	if cache == nil {
		panic("autocert: cache cannot be nil")
	}
	if len(hostnames) == 0 {
		panic("autocert: hostnames cannot be empty")
	}
	for _, hostname := range hostnames {
		if strings.TrimSpace(hostname) == "" {
			panic("autocert: hostnames cannot contain an empty hostname")
		}
	}
	hostnames = slices.Clone(hostnames)
	return &Manager{
		manager: &autocert.Manager{
			Cache:      cache,
			Prompt:     autocert.AcceptTOS,
			HostPolicy: autocert.HostWhitelist(hostnames...),
		},
		hostnames: hostnames,
	}
}

// GetCertificate returns a TLS certificate for the given client hello.
func (m *Manager) GetCertificate(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	return m.manager.GetCertificate(hello)
}

// HTTPHandler wraps the given handler to handle ACME HTTP-01 challenges.
func (m *Manager) HTTPHandler(fallback http.Handler) http.Handler {
	return m.manager.HTTPHandler(fallback)
}

// Hostnames returns the list of hostnames configured for this manager.
func (m *Manager) Hostnames() []string {
	result := make([]string, len(m.hostnames))
	copy(result, m.hostnames)
	return result
}
