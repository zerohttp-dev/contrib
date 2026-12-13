package jwtauth

import (
	"context"
	"fmt"
	"time"

	"go.zerohttp.dev/zerohttp/v2/middleware/jwtauth"
	"go.zerohttp.dev/zerohttp/v2/storage"
)

// StorageAdapter wraps storage.Storage to provide token revocation and atomic
// consumption. This adapter allows jwtauth to use any storage backend that
// implements storage.Storage (e.g. Redis, PostgreSQL, in-memory) for token
// revocation.
//
// The backend must implement storage.Claimer. ClaimToken uses Claim, which
// makes refresh token consumption atomic without a lock. RevokeToken,
// RevokeSession, IsTokenRevoked, and IsSessionRevoked use the ordinary Set and
// Get operations.
//
// The adapter does not close the backend. The caller that created the backend
// owns it and can share it with other middleware.
//
// Example usage:
//
//	redisStorage := redisstorage.New(redisClient, redisstorage.Config{
//	    KeyPrefix: "app:",
//	})
//
//	cfg := jwtauth.Config{
//	    KeySet:  keySet,
//	    Storage: redisStorage,
//	}
//	store, err := jwtauth.NewTokenStore(cfg)
type StorageAdapter struct {
	storage storage.Storage
	claimer storage.Claimer
	prefix  string
}

// StorageAdapterConfig configures the StorageAdapter.
type StorageAdapterConfig struct {
	// KeyPrefix is the prefix for keys.
	// Default: "jwt"
	KeyPrefix string
}

// DefaultStorageAdapterConfig is the default configuration for StorageAdapter.
var DefaultStorageAdapterConfig = StorageAdapterConfig{
	KeyPrefix: "jwt",
}

// NewStorageAdapter creates a StorageAdapter from a storage.Storage backend.
//
// The backend must implement storage.Claimer. It returns
// jwtauth.ErrAtomicConsumeNotSupported when it does not, so a store that
// cannot enforce single-use consumption is rejected before the first request.
//
// Configuration is applied via variadic StorageAdapterConfig (allowing inline construction).
// If no config is provided, defaults are used.
// If multiple configs are provided, the first one is used.
func NewStorageAdapter(s storage.Storage, cfg ...StorageAdapterConfig) (*StorageAdapter, error) {
	if s == nil {
		return nil, storage.ErrNilStorage
	}
	claimer, ok := s.(storage.Claimer)
	if !ok {
		return nil, jwtauth.ErrAtomicConsumeNotSupported
	}

	c := DefaultStorageAdapterConfig
	if len(cfg) > 0 {
		userCfg := cfg[0]
		if userCfg.KeyPrefix != "" {
			c.KeyPrefix = userCfg.KeyPrefix
		}
	}
	return &StorageAdapter{
		storage: s,
		claimer: claimer,
		prefix:  c.KeyPrefix,
	}, nil
}

func (a *StorageAdapter) tokenKey(key string) string {
	return a.prefix + ":token:" + key
}

func (a *StorageAdapter) sessionKey(sid string) string {
	return a.prefix + ":session:" + sid
}

// RevokeToken marks a specific token as revoked.
func (a *StorageAdapter) RevokeToken(ctx context.Context, key string, ttl time.Duration) error {
	return a.storage.Set(ctx, a.tokenKey(key), []byte("1"), ttl)
}

// RevokeSession marks an entire session as revoked.
func (a *StorageAdapter) RevokeSession(ctx context.Context, sid string, ttl time.Duration) error {
	return a.storage.Set(ctx, a.sessionKey(sid), []byte("1"), ttl)
}

// IsTokenRevoked checks if a specific token has been revoked.
func (a *StorageAdapter) IsTokenRevoked(ctx context.Context, key string) (bool, error) {
	_, found, err := a.storage.Get(ctx, a.tokenKey(key))
	if err != nil {
		return false, fmt.Errorf("failed to check token revocation: %w", err)
	}
	return found, nil
}

// IsSessionRevoked checks if a session has been revoked.
func (a *StorageAdapter) IsSessionRevoked(ctx context.Context, sid string) (bool, error) {
	_, found, err := a.storage.Get(ctx, a.sessionKey(sid))
	if err != nil {
		return false, fmt.Errorf("failed to check session revocation: %w", err)
	}
	return found, nil
}

// ClaimToken atomically claims a token for consumption. It returns true only
// for the caller that created the token marker.
func (a *StorageAdapter) ClaimToken(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	return a.claimer.Claim(ctx, a.tokenKey(key), []byte("1"), ttl)
}
