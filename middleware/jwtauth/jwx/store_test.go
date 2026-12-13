package jwtauth

import (
	"context"
	"testing"
	"time"

	"go.zerohttp.dev/zerohttp/v2/middleware/jwtauth"
	"go.zerohttp.dev/zerohttp/v2/storage"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

// memoryStorage is a simple in-memory implementation of storage.Storage and
// storage.Claimer for testing.
type memoryStorage struct {
	data map[string][]byte
}

func newMemoryStorage() *memoryStorage {
	return &memoryStorage{data: make(map[string][]byte)}
}

func (m *memoryStorage) Get(_ context.Context, key string) ([]byte, bool, error) {
	val, ok := m.data[key]
	return val, ok, nil
}

func (m *memoryStorage) Set(_ context.Context, key string, val []byte, _ time.Duration) error {
	m.data[key] = val
	return nil
}

func (m *memoryStorage) Claim(_ context.Context, key string, val []byte, _ time.Duration) (bool, error) {
	if _, ok := m.data[key]; ok {
		return false, nil
	}
	m.data[key] = val
	return true, nil
}

func (m *memoryStorage) Delete(_ context.Context, key string) error {
	delete(m.data, key)
	return nil
}

func (m *memoryStorage) Close() error {
	return nil
}

func TestNewStorageAdapter(t *testing.T) {
	t.Run("with custom prefix", func(t *testing.T) {
		store := newMemoryStorage()
		adapter, err := NewStorageAdapter(store, StorageAdapterConfig{KeyPrefix: "custom:"})
		zhtest.AssertNoError(t, err)

		zhtest.AssertNotNil(t, adapter)
		zhtest.AssertEqual(t, "custom:", adapter.prefix)
	})

	t.Run("with defaults", func(t *testing.T) {
		store := newMemoryStorage()
		adapter, err := NewStorageAdapter(store)
		zhtest.AssertNoError(t, err)

		zhtest.AssertEqual(t, "jwt", adapter.prefix)
	})

	t.Run("nil storage", func(t *testing.T) {
		_, err := NewStorageAdapter(nil)
		zhtest.AssertErrorIs(t, err, storage.ErrNilStorage)
	})

	t.Run("storage without claimer", func(t *testing.T) {
		// Embedding the Storage interface promotes only Get, Set, Delete, and
		// Close, so the dynamic value's Claim method is hidden.
		plain := struct{ storage.Storage }{Storage: newMemoryStorage()}

		_, err := NewStorageAdapter(plain)
		zhtest.AssertErrorIs(t, err, jwtauth.ErrAtomicConsumeNotSupported)
	})
}

func TestStorageAdapter_tokenKey(t *testing.T) {
	store := newMemoryStorage()

	tests := []struct {
		name     string
		prefix   string
		key      string
		expected string
	}{
		{
			name:     "with custom prefix",
			prefix:   "test",
			key:      "user123:abc",
			expected: "test:token:user123:abc",
		},
		{
			name:     "with default prefix",
			prefix:   "",
			key:      "user123:abc",
			expected: "jwt:token:user123:abc",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			adapter, err := NewStorageAdapter(store, StorageAdapterConfig{KeyPrefix: tt.prefix})
			zhtest.AssertNoError(t, err)
			result := adapter.tokenKey(tt.key)
			zhtest.AssertEqual(t, tt.expected, result)
		})
	}
}

func TestStorageAdapter_sessionKey(t *testing.T) {
	store := newMemoryStorage()

	tests := []struct {
		name     string
		prefix   string
		sid      string
		expected string
	}{
		{
			name:     "with custom prefix",
			prefix:   "test",
			sid:      "session-abc",
			expected: "test:session:session-abc",
		},
		{
			name:     "with default prefix",
			prefix:   "",
			sid:      "session-abc",
			expected: "jwt:session:session-abc",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			adapter, err := NewStorageAdapter(store, StorageAdapterConfig{KeyPrefix: tt.prefix})
			zhtest.AssertNoError(t, err)
			result := adapter.sessionKey(tt.sid)
			zhtest.AssertEqual(t, tt.expected, result)
		})
	}
}

func TestStorageAdapter(t *testing.T) {
	store := newMemoryStorage()
	adapter, err := NewStorageAdapter(store, StorageAdapterConfig{KeyPrefix: "test:"})
	zhtest.AssertNoError(t, err)
	ctx := context.Background()

	t.Run("revoke and check token", func(t *testing.T) {
		err := adapter.RevokeToken(ctx, "token-123", 15*time.Minute)
		zhtest.AssertNoError(t, err)

		revoked, err := adapter.IsTokenRevoked(ctx, "token-123")
		zhtest.AssertNoError(t, err)
		zhtest.AssertTrue(t, revoked)

		// Non-revoked token
		revoked, err = adapter.IsTokenRevoked(ctx, "token-456")
		zhtest.AssertNoError(t, err)
		zhtest.AssertFalse(t, revoked)
	})

	t.Run("revoke and check session", func(t *testing.T) {
		err := adapter.RevokeSession(ctx, "session-abc", 7*24*time.Hour)
		zhtest.AssertNoError(t, err)

		revoked, err := adapter.IsSessionRevoked(ctx, "session-abc")
		zhtest.AssertNoError(t, err)
		zhtest.AssertTrue(t, revoked)

		// Non-revoked session
		revoked, err = adapter.IsSessionRevoked(ctx, "session-def")
		zhtest.AssertNoError(t, err)
		zhtest.AssertFalse(t, revoked)
	})

	t.Run("claim token", func(t *testing.T) {
		claimed, err := adapter.ClaimToken(ctx, "token-789", time.Minute)
		zhtest.AssertNoError(t, err)
		zhtest.AssertTrue(t, claimed)

		claimed, err = adapter.ClaimToken(ctx, "token-789", time.Minute)
		zhtest.AssertNoError(t, err)
		zhtest.AssertFalse(t, claimed)
	})
}

func TestStorageAdapter_IsTokenRevoked_Error(t *testing.T) {
	// Test with a storage that returns an error
	errStorage := &errorStorage{err: context.Canceled}
	adapter, err := NewStorageAdapter(errStorage, StorageAdapterConfig{KeyPrefix: "test:"})
	zhtest.AssertNoError(t, err)
	ctx := context.Background()

	_, err = adapter.IsTokenRevoked(ctx, "token-123")
	zhtest.AssertError(t, err)
}

func TestStorageAdapter_IsSessionRevoked_Error(t *testing.T) {
	// Test with a storage that returns an error
	errStorage := &errorStorage{err: context.Canceled}
	adapter, err := NewStorageAdapter(errStorage, StorageAdapterConfig{KeyPrefix: "test:"})
	zhtest.AssertNoError(t, err)
	ctx := context.Background()

	_, err = adapter.IsSessionRevoked(ctx, "session-abc")
	zhtest.AssertError(t, err)
}

// errorStorage is a storage that always returns an error (for testing error handling).
type errorStorage struct {
	err error
}

func (e *errorStorage) Get(_ context.Context, _ string) ([]byte, bool, error) {
	return nil, false, e.err
}

func (e *errorStorage) Set(_ context.Context, _ string, _ []byte, _ time.Duration) error {
	return e.err
}

func (e *errorStorage) Claim(_ context.Context, _ string, _ []byte, _ time.Duration) (bool, error) {
	return false, e.err
}

func (e *errorStorage) Delete(_ context.Context, _ string) error {
	return e.err
}

func (e *errorStorage) Close() error {
	return e.err
}

// Compile-time interface checks
var (
	_ storage.Storage = (*memoryStorage)(nil)
	_ storage.Claimer = (*memoryStorage)(nil)
	_ storage.Storage = (*errorStorage)(nil)
	_ storage.Claimer = (*errorStorage)(nil)
)
