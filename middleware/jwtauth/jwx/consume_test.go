package jwtauth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.zerohttp.dev/zerohttp/v2/middleware/jwtauth"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func TestTokenStore_Consume(t *testing.T) {
	backend := newTestStorage()
	store := mustTokenStore(t, Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	ctx := context.Background()
	exp := time.Now().Add(time.Hour).Truncate(time.Second)
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"sid": "session-id",
		"exp": float64(exp.Unix()),
	}

	consumed, err := store.Consume(ctx, claims)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, consumed)

	consumed, err = store.Consume(ctx, claims)
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, consumed)

	revoked, err := store.IsRevoked(ctx, claims)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, revoked)

	zhtest.AssertTrue(t, backend.has("jwt:token:user123:token-id"))
	zhtest.AssertFalse(t, backend.has("jwt:session:session-id"))
	tokenTTL := backend.ttl("jwt:token:user123:token-id")
	zhtest.AssertTrue(t, tokenTTL > 59*time.Minute && tokenTTL <= time.Hour)
}

func TestTokenStore_ConsumeAlreadyRevoked(t *testing.T) {
	store := mustTokenStore(t, Config{
		KeySet:  createTestKeySet(t),
		Storage: newTestStorage(),
	})
	ctx := context.Background()
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"exp": float64(time.Now().Add(time.Hour).Unix()),
	}

	zhtest.AssertNoError(t, store.Revoke(ctx, claims))

	consumed, err := store.Consume(ctx, claims)
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, consumed)
}

func TestTokenStore_ConsumeConcurrent(t *testing.T) {
	store := mustTokenStore(t, Config{
		KeySet:  createTestKeySet(t),
		Storage: newTestStorage(),
	})
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"sid": "session-id",
		"exp": float64(time.Now().Add(time.Hour).Unix()),
	}

	const callers = 20
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make(chan bool, callers)
	for range callers {
		wg.Go(func() {
			<-start
			consumed, err := store.Consume(context.Background(), claims)
			if err != nil {
				t.Errorf("Consume: %v", err)
			}
			results <- consumed
		})
	}
	close(start)
	wg.Wait()
	close(results)

	winners := 0
	for consumed := range results {
		if consumed {
			winners++
		}
	}
	zhtest.AssertEqual(t, 1, winners)
}

func TestTokenStore_ConsumeSharedSessionSequential(t *testing.T) {
	store := mustTokenStore(t, Config{
		KeySet:  createTestKeySet(t),
		Storage: newTestStorage(),
	})
	exp := float64(time.Now().Add(time.Hour).Unix())
	first := map[string]any{
		"sub": "user123",
		"jti": "jti-1",
		"sid": "session-id",
		"exp": exp,
	}
	second := map[string]any{
		"sub": "user123",
		"jti": "jti-2",
		"sid": "session-id",
		"exp": exp,
	}

	consumed, err := store.Consume(context.Background(), first)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, consumed)

	// Consume claims only the presented token, so another token in the same
	// session remains consumable.
	consumed, err = store.Consume(context.Background(), second)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, consumed)
}

func TestTokenStore_ConsumeSharedSessionConcurrent(t *testing.T) {
	store := mustTokenStore(t, Config{
		KeySet:  createTestKeySet(t),
		Storage: newTestStorage(),
	})
	exp := float64(time.Now().Add(time.Hour).Unix())
	claims := []map[string]any{
		{"sub": "user123", "jti": "jti-1", "sid": "session-id", "exp": exp},
		{"sub": "user123", "jti": "jti-2", "sid": "session-id", "exp": exp},
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	results := make(chan bool, len(claims))
	for _, c := range claims {
		wg.Go(func() {
			<-start
			consumed, err := store.Consume(context.Background(), c)
			if err != nil {
				t.Errorf("Consume: %v", err)
			}
			results <- consumed
		})
	}
	close(start)
	wg.Wait()
	close(results)

	// Tokens in one session have distinct token keys, so each caller claims
	// its own token.
	winners := 0
	for consumed := range results {
		if consumed {
			winners++
		}
	}
	zhtest.AssertEqual(t, len(claims), winners)
}

func TestTokenStore_ConsumeClaimError(t *testing.T) {
	backend := newTestStorage()
	backend.claimErr = errors.New("claim unavailable")
	store := mustTokenStore(t, Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"sid": "session-id",
		"exp": float64(time.Now().Add(time.Hour).Unix()),
	}

	consumed, err := store.Consume(context.Background(), claims)
	zhtest.AssertFalse(t, consumed)
	zhtest.AssertErrorContains(t, err, "failed to consume token")
	zhtest.AssertFalse(t, backend.has("jwt:token:user123:token-id"))
	zhtest.AssertFalse(t, backend.has("jwt:session:session-id"))
}

func TestTokenStore_ConsumeIncompleteClaims(t *testing.T) {
	exp := float64(time.Now().Add(time.Hour).Unix())

	t.Run("missing exp", func(t *testing.T) {
		store := mustTokenStore(t, Config{
			KeySet:  createTestKeySet(t),
			Storage: newTestStorage(),
		})

		consumed, err := store.Consume(context.Background(), map[string]any{
			"sub": "user123",
			"jti": "token-id",
		})
		zhtest.AssertFalse(t, consumed)
		zhtest.AssertErrorIs(t, err, jwtauth.ErrTokenNotConsumable)
	})

	t.Run("expired exp", func(t *testing.T) {
		store := mustTokenStore(t, Config{
			KeySet:  createTestKeySet(t),
			Storage: newTestStorage(),
		})

		consumed, err := store.Consume(context.Background(), map[string]any{
			"sub": "user123",
			"jti": "token-id",
			"exp": float64(time.Now().Add(-time.Minute).Unix()),
		})
		zhtest.AssertNoError(t, err)
		zhtest.AssertFalse(t, consumed)
	})

	t.Run("empty key and sid", func(t *testing.T) {
		store := mustTokenStore(t, Config{
			KeySet:       createTestKeySet(t),
			Storage:      newTestStorage(),
			TokenKeyFunc: func(map[string]any) string { return "" },
		})

		consumed, err := store.Consume(context.Background(), map[string]any{
			"sub": "user123",
			"exp": exp,
		})
		zhtest.AssertFalse(t, consumed)
		zhtest.AssertErrorIs(t, err, jwtauth.ErrTokenNotConsumable)
	})
}

func TestTokenStore_ConsumeWithoutTokenKey(t *testing.T) {
	backend := newTestStorage()
	store := mustTokenStore(t, Config{
		KeySet:       createTestKeySet(t),
		Storage:      backend,
		TokenKeyFunc: func(map[string]any) string { return "" },
	})
	claims := map[string]any{
		"sub": "user123",
		"sid": "session-id",
		"exp": float64(time.Now().Add(time.Hour).Unix()),
	}

	// Consume claims the token identified by the claims, so a missing token
	// key cannot be replaced by claiming the whole session.
	consumed, err := store.Consume(context.Background(), claims)
	zhtest.AssertFalse(t, consumed)
	zhtest.AssertErrorIs(t, err, jwtauth.ErrTokenNotConsumable)
	zhtest.AssertFalse(t, backend.has("jwt:session:session-id"))
}

func TestTokenStore_ConsumeKeyOnly(t *testing.T) {
	backend := newTestStorage()
	store := mustTokenStore(t, Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	exp := time.Now().Add(time.Hour).Truncate(time.Second)
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"exp": float64(exp.Unix()),
	}

	consumed, err := store.Consume(context.Background(), claims)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, consumed)
	zhtest.AssertTrue(t, backend.has("jwt:token:user123:token-id"))
	ttl := backend.ttl("jwt:token:user123:token-id")
	zhtest.AssertTrue(t, ttl > 59*time.Minute && ttl <= time.Hour)
}

func TestTokenStore_ConsumeTokenRevokedWithSession(t *testing.T) {
	backend := newTestStorage()
	store := mustConcreteTokenStore(t, Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	ctx := context.Background()
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"sid": "session-id",
		"exp": float64(time.Now().Add(time.Hour).Unix()),
	}

	zhtest.AssertNoError(t, store.adapter.RevokeToken(ctx, "user123:token-id", time.Hour))

	consumed, err := store.Consume(ctx, claims)
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, consumed)
	zhtest.AssertFalse(t, backend.has("jwt:session:session-id"))
}

func TestTokenStore_ConsumeRevokedSession(t *testing.T) {
	backend := newTestStorage()
	store := mustConcreteTokenStore(t, Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	ctx := context.Background()
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"sid": "session-id",
		"exp": float64(time.Now().Add(time.Hour).Unix()),
	}

	zhtest.AssertNoError(t, store.adapter.RevokeSession(ctx, "session-id", time.Hour))

	consumed, err := store.Consume(ctx, claims)
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, consumed)
	zhtest.AssertFalse(t, backend.has("jwt:token:user123:token-id"))
}

func TestTokenStore_ConsumeSessionCheckError(t *testing.T) {
	backend := newTestStorage()
	backend.getErr = errors.New("read unavailable")
	store := mustTokenStore(t, Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"sid": "session-id",
		"exp": float64(time.Now().Add(time.Hour).Unix()),
	}

	consumed, err := store.Consume(context.Background(), claims)
	zhtest.AssertFalse(t, consumed)
	zhtest.AssertErrorContains(t, err, "failed to check session revocation")
}

func TestClaimExpiration(t *testing.T) {
	exp := time.Now().Add(time.Hour).Truncate(time.Second)

	tests := []struct {
		name  string
		value any
	}{
		{"int64", exp.Unix()},
		{"int", int(exp.Unix())},
		{"float64", float64(exp.Unix())},
		{"json.Number int", json.Number(fmt.Sprintf("%d", exp.Unix()))},
		{"json.Number float", json.Number(fmt.Sprintf("%d.0", exp.Unix()))},
		{"time.Time", exp},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := claimExpiration(map[string]any{"exp": tt.value})
			zhtest.AssertTrue(t, ok)
			zhtest.AssertTrue(t, got.Equal(exp))
		})
	}

	_, ok := claimExpiration(map[string]any{})
	zhtest.AssertFalse(t, ok)
	_, ok = claimExpiration(map[string]any{"exp": "invalid"})
	zhtest.AssertFalse(t, ok)
}
