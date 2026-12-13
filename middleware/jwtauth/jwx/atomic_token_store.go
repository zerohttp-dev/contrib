package jwtauth

import (
	"context"
	"fmt"
	"time"

	"go.zerohttp.dev/zerohttp/v2/middleware/jwtauth"
	"go.zerohttp.dev/zerohttp/v2/storage"
)

const (
	consumeLockTTL       = jwtauth.ConsumeLockTTL
	consumeUnlockTimeout = jwtauth.ConsumeUnlockTimeout
)

// consumeTimeout is a variable so tests can exercise lock expiry during an
// operation.
var consumeTimeout = jwtauth.ConsumeTimeout

// AtomicTokenStore extends TokenStore with atomic refresh token consumption.
// It implements the zerohttp jwtauth.ConsumingStore interface.
//
// Use NewAtomicTokenStore when the storage backend implements storage.Locker,
// such as the Redis storage adapter in this repository. zerohttp's
// RefreshTokenHandler then uses Consume for single-use refresh rotation instead
// of the non-atomic IsRevoked and Revoke fallback.
//
// Validate, Generate, Revoke, IsRevoked, and Close come from the embedded
// TokenStore. Consume takes precedence when the store is passed to
// RefreshTokenHandler.
type AtomicTokenStore struct {
	*TokenStore
	locker storage.Locker
}

var _ jwtauth.ConsumingStore = (*AtomicTokenStore)(nil)

// NewAtomicTokenStore creates an AtomicTokenStore with the given configuration.
// It has the same requirements and defaults as NewTokenStore and additionally
// requires Storage to implement storage.Locker.
//
// Panics if KeySet is nil or empty, Storage is nil, or Storage does not
// implement storage.Locker.
func NewAtomicTokenStore(cfg Config) *AtomicTokenStore {
	store := NewTokenStore(cfg)

	locker, ok := cfg.Storage.(storage.Locker)
	if !ok {
		panic(fmt.Errorf("jwtauth: storage must implement storage.Locker for atomic token consumption, got %T", cfg.Storage))
	}

	return &AtomicTokenStore{
		TokenStore: store,
		locker:     locker,
	}
}

// Consume atomically checks and revokes the presented token, and reports
// whether this caller performed the revocation.
//
// Consume revokes only the token identified by the claims, matching the core
// jwtauth.ConsumingStore contract. A revoked session (for example after
// logout) makes Consume return false, but other tokens in the same session
// remain valid. Use Revoke to revoke a whole session.
//
// Claims without a usable token key or expiration return
// jwtauth.ErrTokenNotConsumable. If another caller holds the consume lock,
// Consume returns jwtauth.ErrConsumeInProgress so the handler can answer with
// a retryable status instead of reporting the token as revoked.
//
// A storage operation that exceeds consumeTimeout leaves the lock held for
// the remainder of its TTL, so retries can receive ErrConsumeInProgress until
// the lock expires.
func (s *AtomicTokenStore) Consume(ctx context.Context, claims map[string]any) (bool, error) {
	key := s.config.TokenKeyFunc(claims)
	sid, _ := claims["sid"].(string)
	exp, hasExp := claimExpiration(claims)

	if !hasExp || key == "" {
		return false, jwtauth.ErrTokenNotConsumable
	}

	ttl := time.Until(exp)
	if ttl <= 0 {
		return false, nil
	}

	lockKey := s.consumeLockKey(key, sid)

	// Detach from request cancellation so a disconnected client cannot leave
	// the consume lock held without completing the revocation.
	opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), consumeTimeout)
	defer cancel()

	lockToken, acquired, err := s.locker.Lock(opCtx, lockKey, consumeLockTTL)
	if err != nil {
		return false, fmt.Errorf("failed to lock token for consumption: %w", err)
	}
	if !acquired {
		return false, jwtauth.ErrConsumeInProgress
	}
	defer func() {
		// If the operation context expired, the process may have stalled past
		// the lock TTL and another caller may own the lock now. Leave it to
		// expire instead of deleting someone else's lock.
		if opCtx.Err() != nil {
			return
		}
		unlockCtx, unlockCancel := context.WithTimeout(context.WithoutCancel(ctx), consumeUnlockTimeout)
		defer unlockCancel()
		_ = s.locker.Unlock(unlockCtx, lockKey, lockToken)
	}()

	// A session revocation is authoritative: a token in a logged-out session
	// cannot be consumed, even though Consume does not revoke the session.
	if sid != "" {
		revoked, err := s.adapter.IsSessionRevoked(opCtx, sid)
		if err != nil {
			return false, fmt.Errorf("failed to check session revocation: %w", err)
		}
		if revoked {
			return false, nil
		}
	}

	if err := opCtx.Err(); err != nil {
		return false, fmt.Errorf("consume operation expired: %w", err)
	}
	revoked, err := s.adapter.IsTokenRevoked(opCtx, key)
	if err != nil {
		return false, fmt.Errorf("failed to check token revocation: %w", err)
	}
	if revoked {
		return false, nil
	}
	if err := opCtx.Err(); err != nil {
		return false, fmt.Errorf("consume operation expired: %w", err)
	}
	if err := s.adapter.RevokeToken(opCtx, key, ttl); err != nil {
		return false, fmt.Errorf("failed to revoke token: %w", err)
	}

	return true, nil
}

// consumeLockKey serializes consumption per session when a sid is present, so
// concurrent refreshes in one session cannot both pass the revocation check.
func (s *AtomicTokenStore) consumeLockKey(key, sid string) string {
	if sid != "" {
		return s.adapter.sessionKey(sid) + ":consume-lock"
	}
	return s.adapter.tokenKey(key) + ":consume-lock"
}
