package jwtauth

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v3/jwa"
	"github.com/lestrrat-go/jwx/v3/jwk"
	"github.com/lestrrat-go/jwx/v3/jwt"

	"go.zerohttp.dev/zerohttp/v2/middleware/jwtauth"
	"go.zerohttp.dev/zerohttp/v2/storage"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

// testStorage is a thread-safe in-memory implementation of storage.Storage
// and storage.Claimer for testing.
type testStorage struct {
	mu       sync.Mutex
	data     map[string][]byte
	ttls     map[string]time.Duration
	getErr   error
	setErr   error
	claimErr error
}

func newTestStorage() *testStorage {
	return &testStorage{
		data: make(map[string][]byte),
		ttls: make(map[string]time.Duration),
	}
}

func (m *testStorage) Get(_ context.Context, key string) ([]byte, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.getErr != nil {
		return nil, false, m.getErr
	}
	val, ok := m.data[key]
	return val, ok, nil
}

func (m *testStorage) Set(_ context.Context, key string, val []byte, ttl time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.setErr != nil {
		return m.setErr
	}
	m.data[key] = val
	m.ttls[key] = ttl
	return nil
}

func (m *testStorage) Claim(_ context.Context, key string, val []byte, ttl time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.claimErr != nil {
		return false, m.claimErr
	}
	if _, ok := m.data[key]; ok {
		return false, nil
	}
	m.data[key] = val
	m.ttls[key] = ttl
	return true, nil
}

func (m *testStorage) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, key)
	delete(m.ttls, key)
	return nil
}

func (m *testStorage) ttl(key string) time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ttls[key]
}

func (m *testStorage) has(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.data[key]
	return ok
}

func (m *testStorage) Close() error {
	return nil
}

var (
	_ storage.Storage = (*testStorage)(nil)
	_ storage.Claimer = (*testStorage)(nil)
)

func createTestStorage() storage.Storage {
	return newTestStorage()
}

func createTestKeySet(t *testing.T) jwk.Set {
	rawKey := []byte("your-secret-key-at-least-32-bytes-long!")
	key, err := jwk.Import(rawKey)
	zhtest.AssertNoError(t, err)

	keySet := jwk.NewSet()
	err = keySet.AddKey(key)
	zhtest.AssertNoError(t, err)

	return keySet
}

func mustTokenStore(t *testing.T, cfg Config) TokenStore {
	t.Helper()
	store, err := NewTokenStore(cfg)
	zhtest.AssertNoError(t, err)
	return store
}

func mustConcreteTokenStore(t *testing.T, cfg Config) *tokenStore {
	t.Helper()
	store, err := NewTokenStore(cfg)
	zhtest.AssertNoError(t, err)
	ts, ok := store.(*tokenStore)
	zhtest.AssertTrue(t, ok)
	return ts
}

func TestNewTokenStore(t *testing.T) {
	keySet := createTestKeySet(t)
	store := createTestStorage()

	t.Run("valid configuration", func(t *testing.T) {
		cfg := Config{
			KeySet:  keySet,
			Storage: store,
		}
		tokenStore := mustTokenStore(t, cfg)
		zhtest.AssertNotNil(t, tokenStore)
	})

	t.Run("missing key set", func(t *testing.T) {
		_, err := NewTokenStore(Config{Storage: store})
		zhtest.AssertErrorIs(t, err, ErrMissingKeySet)
	})

	t.Run("empty key set", func(t *testing.T) {
		_, err := NewTokenStore(Config{KeySet: jwk.NewSet(), Storage: store})
		zhtest.AssertErrorIs(t, err, ErrNoKeys)
	})

	t.Run("missing storage", func(t *testing.T) {
		_, err := NewTokenStore(Config{KeySet: keySet})
		zhtest.AssertErrorIs(t, err, ErrMissingStorage)
	})

	t.Run("storage without claimer", func(t *testing.T) {
		// Embedding the Storage interface promotes only Get, Set, Delete, and
		// Close, so the dynamic value's Claim method is hidden.
		plain := struct{ storage.Storage }{Storage: newTestStorage()}

		_, err := NewTokenStore(Config{KeySet: keySet, Storage: plain})
		zhtest.AssertErrorIs(t, err, jwtauth.ErrAtomicConsumeNotSupported)
	})
}

func TestTokenStore_Generate(t *testing.T) {
	keySet := createTestKeySet(t)
	store := createTestStorage()

	cfg := Config{
		KeySet:    keySet,
		Algorithm: jwa.HS256(),
		Storage:   store,
		Issuer:    "test-issuer",
		Audience:  "test-audience",
	}
	tokenStore := mustTokenStore(t, cfg)

	ctx := context.Background()

	t.Run("generate access token", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user123",
			"sid": "session-abc",
		}

		token, err := tokenStore.Generate(ctx, claims, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)
		zhtest.AssertNotEmpty(t, token)
	})

	t.Run("generate refresh token", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user123",
			"sid": "session-abc",
		}

		token, err := tokenStore.Generate(ctx, claims, jwtauth.RefreshToken, 7*24*time.Hour)
		zhtest.AssertNoError(t, err)
		zhtest.AssertNotEmpty(t, token)
	})

	t.Run("nil claims returns empty map", func(t *testing.T) {
		token, err := tokenStore.Generate(ctx, nil, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)
		zhtest.AssertNotEmpty(t, token)
	})

	t.Run("generate with various claim types", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user123",
			"aud": []string{"test-audience", "audience2"},
			"iat": time.Now().Unix(),
			"nbf": time.Now().Unix(),
			"jti": "token-id-123",
		}

		token, err := tokenStore.Generate(ctx, claims, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)
		zhtest.AssertNotEmpty(t, token)

		// Validate and check claims preserved
		validated, err := tokenStore.Validate(ctx, token)
		zhtest.AssertNoError(t, err)
		m := validated.(map[string]any)
		zhtest.AssertEqual(t, "user123", m["sub"])
	})

	t.Run("generate with aud as []interface{}", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user123",
			"aud": []any{"audience1", "audience2"},
		}

		token, err := tokenStore.Generate(ctx, claims, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)
		zhtest.AssertNotEmpty(t, token)
	})

	t.Run("generate with iat as time.Time", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user123",
			"iat": time.Now(),
		}

		token, err := tokenStore.Generate(ctx, claims, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)
		zhtest.AssertNotEmpty(t, token)
	})

	t.Run("generate with nbf as time.Time", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user123",
			"nbf": time.Now(),
		}

		token, err := tokenStore.Generate(ctx, claims, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)
		zhtest.AssertNotEmpty(t, token)
	})

	t.Run("generate with exp set in claims", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user123",
			"exp": time.Now().Add(time.Hour).Unix(),
		}

		token, err := tokenStore.Generate(ctx, claims, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)
		zhtest.AssertNotEmpty(t, token)
	})

	t.Run("generate with iat and nbf as float64", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user123",
			"iat": float64(time.Now().Unix()),
			"nbf": float64(time.Now().Unix()),
		}

		token, err := tokenStore.Generate(ctx, claims, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)
		zhtest.AssertNotEmpty(t, token)
	})
}

func TestTokenStore_Validate(t *testing.T) {
	keySet := createTestKeySet(t)
	store := createTestStorage()

	cfg := Config{
		KeySet:    keySet,
		Algorithm: jwa.HS256(),
		Storage:   store,
	}
	tokenStore := mustTokenStore(t, cfg)

	ctx := context.Background()

	t.Run("validate valid token", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user123",
			"sid": "session-abc",
		}

		token, err := tokenStore.Generate(ctx, claims, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)

		validatedClaims, err := tokenStore.Validate(ctx, token)
		zhtest.AssertNoError(t, err)
		zhtest.AssertNotNil(t, validatedClaims)

		// Check claims were preserved
		m, ok := validatedClaims.(map[string]any)
		zhtest.AssertTrue(t, ok)
		zhtest.AssertEqual(t, "user123", m["sub"])
		zhtest.AssertEqual(t, "session-abc", m["sid"])
	})

	t.Run("validate invalid token", func(t *testing.T) {
		_, err := tokenStore.Validate(ctx, "invalid.token.here")
		zhtest.AssertError(t, err)
	})

	t.Run("validate with issuer", func(t *testing.T) {
		cfgWithIssuer := Config{
			KeySet:         keySet,
			Algorithm:      jwa.HS256(),
			Storage:        store,
			Issuer:         "expected-issuer",
			ValidateIssuer: true,
		}
		tokenStoreWithIssuer := mustTokenStore(t, cfgWithIssuer)

		claims := map[string]any{
			"sub": "user123",
			"iss": "expected-issuer",
		}

		token, err := tokenStoreWithIssuer.Generate(ctx, claims, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)

		_, err = tokenStoreWithIssuer.Validate(ctx, token)
		zhtest.AssertNoError(t, err)
	})

	t.Run("validate with wrong issuer fails", func(t *testing.T) {
		cfgWithIssuer := Config{
			KeySet:         keySet,
			Algorithm:      jwa.HS256(),
			Storage:        store,
			Issuer:         "expected-issuer",
			ValidateIssuer: true,
		}
		tokenStoreWithIssuer := mustTokenStore(t, cfgWithIssuer)

		claims := map[string]any{
			"sub": "user123",
			"iss": "wrong-issuer",
		}

		token, err := tokenStoreWithIssuer.Generate(ctx, claims, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)

		_, err = tokenStoreWithIssuer.Validate(ctx, token)
		zhtest.AssertError(t, err)
	})

	t.Run("validate with audience", func(t *testing.T) {
		cfgWithAudience := Config{
			KeySet:           keySet,
			Algorithm:        jwa.HS256(),
			Storage:          store,
			Audience:         "expected-audience",
			ValidateAudience: true,
		}
		tokenStoreWithAudience := mustTokenStore(t, cfgWithAudience)

		claims := map[string]any{
			"sub": "user123",
			"aud": "expected-audience",
		}

		token, err := tokenStoreWithAudience.Generate(ctx, claims, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)

		_, err = tokenStoreWithAudience.Validate(ctx, token)
		zhtest.AssertNoError(t, err)
	})

	t.Run("validate with wrong audience fails", func(t *testing.T) {
		cfgWithAudience := Config{
			KeySet:           keySet,
			Algorithm:        jwa.HS256(),
			Storage:          store,
			Audience:         "expected-audience",
			ValidateAudience: true,
		}
		tokenStoreWithAudience := mustTokenStore(t, cfgWithAudience)

		claims := map[string]any{
			"sub": "user123",
			"aud": "wrong-audience",
		}

		token, err := tokenStoreWithAudience.Generate(ctx, claims, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)

		_, err = tokenStoreWithAudience.Validate(ctx, token)
		zhtest.AssertError(t, err)
	})

	t.Run("validate with audience array", func(t *testing.T) {
		cfgWithAudience := Config{
			KeySet:           keySet,
			Algorithm:        jwa.HS256(),
			Storage:          store,
			Audience:         "expected-audience",
			ValidateAudience: true,
		}
		tokenStoreWithAudience := mustTokenStore(t, cfgWithAudience)

		claims := map[string]any{
			"sub": "user123",
			"aud": []string{"other-audience", "expected-audience"},
		}

		token, err := tokenStoreWithAudience.Generate(ctx, claims, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)

		_, err = tokenStoreWithAudience.Validate(ctx, token)
		zhtest.AssertNoError(t, err)
	})

	t.Run("validate with audience []interface{}", func(t *testing.T) {
		cfgWithAudience := Config{
			KeySet:           keySet,
			Algorithm:        jwa.HS256(),
			Storage:          store,
			Audience:         "expected-audience",
			ValidateAudience: true,
		}
		tokenStoreWithAudience := mustTokenStore(t, cfgWithAudience)

		claims := map[string]any{
			"sub": "user123",
			"aud": []any{"expected-audience"},
		}

		token, err := tokenStoreWithAudience.Generate(ctx, claims, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)

		_, err = tokenStoreWithAudience.Validate(ctx, token)
		zhtest.AssertNoError(t, err)
	})
}

func TestTokenStore_Revoke(t *testing.T) {
	keySet := createTestKeySet(t)
	store := createTestStorage()

	cfg := Config{
		KeySet:    keySet,
		Algorithm: jwa.HS256(),
		Storage:   store,
	}
	tokenStore := mustTokenStore(t, cfg)

	ctx := context.Background()

	t.Run("revoke token and session", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user123",
			"sid": "session-abc",
			"exp": time.Now().Add(15 * time.Minute).Unix(),
		}

		err := tokenStore.Revoke(ctx, claims)
		zhtest.AssertNoError(t, err)

		// Check session is revoked
		revoked, err := tokenStore.IsRevoked(ctx, claims)
		zhtest.AssertNoError(t, err)
		zhtest.AssertTrue(t, revoked)
	})

	t.Run("is revoked returns false for non-revoked token", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user456",
			"sid": "session-def",
			"exp": time.Now().Add(15 * time.Minute).Unix(),
		}

		revoked, err := tokenStore.IsRevoked(ctx, claims)
		zhtest.AssertNoError(t, err)
		zhtest.AssertFalse(t, revoked)
	})

	t.Run("revoke token without session", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user789",
			"exp": time.Now().Add(15 * time.Minute).Unix(),
		}

		err := tokenStore.Revoke(ctx, claims)
		zhtest.AssertNoError(t, err)

		revoked, err := tokenStore.IsRevoked(ctx, claims)
		zhtest.AssertNoError(t, err)
		zhtest.AssertTrue(t, revoked)
	})

	t.Run("is revoked with missing exp returns false", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user-no-exp",
		}

		revoked, err := tokenStore.IsRevoked(ctx, claims)
		zhtest.AssertNoError(t, err)
		zhtest.AssertFalse(t, revoked)
	})
}

func TestCalculateTTL(t *testing.T) {
	keySet := createTestKeySet(t)
	store := createTestStorage()
	cfg := Config{
		KeySet:        keySet,
		Algorithm:     jwa.HS256(),
		Storage:       store,
		RevocationTTL: time.Hour,
	}
	tokenStore := mustConcreteTokenStore(t, cfg)

	t.Run("calculateTTL with int64 exp", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user123",
			"exp": time.Now().Add(15 * time.Minute).Unix(),
		}
		ttl := tokenStore.calculateTTL(claims)
		zhtest.AssertTrue(t, ttl > 14*time.Minute && ttl <= 15*time.Minute)
	})

	t.Run("calculateTTL with float64 exp", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user123",
			"exp": float64(time.Now().Add(15 * time.Minute).Unix()),
		}
		ttl := tokenStore.calculateTTL(claims)
		zhtest.AssertTrue(t, ttl > 14*time.Minute && ttl <= 15*time.Minute)
	})

	t.Run("calculateTTL with time.Time exp", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user123",
			"exp": time.Now().Add(15 * time.Minute),
		}
		ttl := tokenStore.calculateTTL(claims)
		zhtest.AssertTrue(t, ttl > 14*time.Minute && ttl <= 15*time.Minute)
	})

	t.Run("calculateTTL with expired token", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user123",
			"exp": time.Now().Add(-15 * time.Minute).Unix(),
		}
		ttl := tokenStore.calculateTTL(claims)
		zhtest.AssertEqual(t, time.Duration(0), ttl)
	})

	t.Run("calculateTTL with no exp uses the revocation fallback", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user123",
		}
		ttl := tokenStore.calculateTTL(claims)
		zhtest.AssertEqual(t, time.Hour, ttl)
	})
}

func TestNormalizeClaims(t *testing.T) {
	t.Run("map[string]any", func(t *testing.T) {
		claims := map[string]any{"sub": "user123"}
		result, err := normalizeClaims(claims)
		zhtest.AssertNoError(t, err)
		zhtest.AssertDeepEqual(t, claims, result)
	})

	t.Run("nil claims", func(t *testing.T) {
		result, err := normalizeClaims(nil)
		zhtest.AssertNoError(t, err)
		zhtest.AssertNotNil(t, result)
		zhtest.AssertEmpty(t, result)
	})

	t.Run("HS256Claims", func(t *testing.T) {
		claims := jwtauth.HS256Claims{"sub": "user123"}
		result, err := normalizeClaims(claims)
		zhtest.AssertNoError(t, err)
		zhtest.AssertDeepEqual(t, map[string]any(claims), result)
	})

	t.Run("custom string-keyed map", func(t *testing.T) {
		type customClaims map[string]any
		claims := customClaims{"sub": "user123", "roles": []string{"admin"}}
		result, err := normalizeClaims(claims)
		zhtest.AssertNoError(t, err)
		zhtest.AssertDeepEqual(t, map[string]any(claims), result)
	})

	t.Run("nil map", func(t *testing.T) {
		var claims map[string]any
		result, err := normalizeClaims(claims)
		zhtest.AssertNoError(t, err)
		zhtest.AssertNotNil(t, result)
		zhtest.AssertEmpty(t, result)
	})

	t.Run("returns a copy", func(t *testing.T) {
		claims := map[string]any{"sub": "user123"}
		result, err := normalizeClaims(claims)
		zhtest.AssertNoError(t, err)
		result["sub"] = "other"
		zhtest.AssertEqual(t, "user123", claims["sub"])
	})

	t.Run("unsupported type", func(t *testing.T) {
		claims := "invalid"
		_, err := normalizeClaims(claims)
		zhtest.AssertError(t, err)
	})
}

func TestTokenStore_Close(t *testing.T) {
	keySet := createTestKeySet(t)
	store := createTestStorage()

	cfg := Config{
		KeySet:    keySet,
		Algorithm: jwa.HS256(),
		Storage:   store,
	}
	tokenStore := mustTokenStore(t, cfg)

	err := tokenStore.Close()
	zhtest.AssertNoError(t, err)
}

// createKeyWithID imports a symmetric key and assigns it the given kid.
func createKeyWithID(t *testing.T, secret, kid string) jwk.Key {
	t.Helper()

	key, err := jwk.Import([]byte(secret))
	zhtest.AssertNoError(t, err)
	zhtest.AssertNoError(t, key.Set(jwk.KeyIDKey, kid))

	return key
}

func TestTokenStore_KeyRotation(t *testing.T) {
	key1 := createKeyWithID(t, "first-secret-key-at-least-32-bytes!!", "key1")
	key2 := createKeyWithID(t, "second-secret-key-at-least-32-bytes!", "key2")

	keySet := jwk.NewSet()
	zhtest.AssertNoError(t, keySet.AddKey(key1))
	zhtest.AssertNoError(t, keySet.AddKey(key2))

	tokenStore := mustTokenStore(t, Config{
		KeySet:    keySet,
		Algorithm: jwa.HS256(),
		Storage:   createTestStorage(),
	})

	ctx := context.Background()

	t.Run("token signed with a rotated key validates", func(t *testing.T) {
		tok, err := jwt.NewBuilder().
			Subject("user123").
			Expiration(time.Now().Add(time.Hour)).
			Build()
		zhtest.AssertNoError(t, err)

		signed, err := jwt.Sign(tok, jwt.WithKey(jwa.HS256(), key2))
		zhtest.AssertNoError(t, err)

		claims, err := tokenStore.Validate(ctx, string(signed))
		zhtest.AssertNoError(t, err)

		m, ok := claims.(map[string]any)
		zhtest.AssertTrue(t, ok)
		zhtest.AssertEqual(t, "user123", m["sub"])
	})

	t.Run("unknown kid is rejected", func(t *testing.T) {
		key3 := createKeyWithID(t, "third-secret-key-at-least-32-bytes!!", "key3")

		tok, err := jwt.NewBuilder().
			Subject("user123").
			Expiration(time.Now().Add(time.Hour)).
			Build()
		zhtest.AssertNoError(t, err)

		signed, err := jwt.Sign(tok, jwt.WithKey(jwa.HS256(), key3))
		zhtest.AssertNoError(t, err)

		_, err = tokenStore.Validate(ctx, string(signed))
		zhtest.AssertError(t, err)
		zhtest.AssertErrorIs(t, err, ErrKeyNotFound)
	})
}

func TestTokenStore_KeySelector(t *testing.T) {
	key1 := createKeyWithID(t, "first-secret-key-at-least-32-bytes!!", "key1")
	key2 := createKeyWithID(t, "second-secret-key-at-least-32-bytes!", "key2")

	keySet := jwk.NewSet()
	zhtest.AssertNoError(t, keySet.AddKey(key1))
	zhtest.AssertNoError(t, keySet.AddKey(key2))

	var calls int
	tokenStore := mustTokenStore(t, Config{
		KeySet:    keySet,
		Algorithm: jwa.HS256(),
		Storage:   createTestStorage(),
		KeySelector: func(_ jwk.Set, _ string, _ map[string]any) (jwk.Key, error) {
			calls++
			return key2, nil
		},
	})

	ctx := context.Background()

	token, err := tokenStore.Generate(ctx, map[string]any{"sub": "user123"}, jwtauth.AccessToken, time.Hour)
	zhtest.AssertNoError(t, err)
	zhtest.AssertEqual(t, 1, calls)

	// The token must be signed with the key returned by the selector.
	_, err = jwt.ParseString(token, jwt.WithKey(jwa.HS256(), key2))
	zhtest.AssertNoError(t, err)

	// Validation must go through the selector too.
	_, err = tokenStore.Validate(ctx, token)
	zhtest.AssertNoError(t, err)
	zhtest.AssertEqual(t, 2, calls)
}

func TestTokenStore_ValidateTimes(t *testing.T) {
	key := createKeyWithID(t, "times-secret-key-at-least-32-bytes!!", "key1")

	keySet := jwk.NewSet()
	zhtest.AssertNoError(t, keySet.AddKey(key))

	sign := func(t *testing.T, exp, nbf time.Time) string {
		t.Helper()

		b := jwt.NewBuilder().Subject("user123")
		if !exp.IsZero() {
			b = b.Expiration(exp)
		}
		if !nbf.IsZero() {
			b = b.NotBefore(nbf)
		}

		tok, err := b.Build()
		zhtest.AssertNoError(t, err)

		signed, err := jwt.Sign(tok, jwt.WithKey(jwa.HS256(), key))
		zhtest.AssertNoError(t, err)

		return string(signed)
	}

	newStore := func(disableExpiration, disableNotBefore bool) *tokenStore {
		return mustConcreteTokenStore(t, Config{
			KeySet:                      keySet,
			Algorithm:                   jwa.HS256(),
			Storage:                     createTestStorage(),
			DisableExpirationValidation: disableExpiration,
			DisableNotBeforeValidation:  disableNotBefore,
		})
	}

	ctx := context.Background()

	t.Run("expired token rejected by default", func(t *testing.T) {
		token := sign(t, time.Now().Add(-time.Hour), time.Time{})
		_, err := newStore(false, false).Validate(ctx, token)
		zhtest.AssertErrorIs(t, err, ErrTokenExpired)
	})

	t.Run("expired token rejected with the documented literal config", func(t *testing.T) {
		token := sign(t, time.Now().Add(-time.Hour), time.Time{})
		store := mustTokenStore(t, Config{
			KeySet:    keySet,
			Algorithm: jwa.HS256(),
			Storage:   createTestStorage(),
		})

		_, err := store.Validate(ctx, token)
		zhtest.AssertErrorIs(t, err, ErrTokenExpired)
	})

	t.Run("expired token accepted when expiration validation is disabled", func(t *testing.T) {
		token := sign(t, time.Now().Add(-time.Hour), time.Time{})
		_, err := newStore(true, false).Validate(ctx, token)
		zhtest.AssertNoError(t, err)
	})

	t.Run("future nbf rejected by default", func(t *testing.T) {
		token := sign(t, time.Now().Add(2*time.Hour), time.Now().Add(time.Hour))
		_, err := newStore(false, false).Validate(ctx, token)
		zhtest.AssertErrorIs(t, err, ErrTokenNotYetValid)
	})

	t.Run("future nbf accepted when not-before validation is disabled", func(t *testing.T) {
		token := sign(t, time.Now().Add(2*time.Hour), time.Now().Add(time.Hour))
		_, err := newStore(false, true).Validate(ctx, token)
		zhtest.AssertNoError(t, err)
	})
}

func TestTokenStore_ValidateRequiresExpiration(t *testing.T) {
	keySet := createTestKeySet(t)
	key, ok := keySet.Key(0)
	zhtest.AssertTrue(t, ok)

	sign := func(t *testing.T, builder *jwt.Builder) string {
		t.Helper()
		tok, err := builder.Build()
		zhtest.AssertNoError(t, err)
		signed, err := jwt.Sign(tok, jwt.WithKey(jwa.HS256(), key))
		zhtest.AssertNoError(t, err)
		return string(signed)
	}

	ctx := context.Background()

	t.Run("missing exp rejected by default", func(t *testing.T) {
		token := sign(t, jwt.NewBuilder().Subject("user123"))
		store := mustTokenStore(t, Config{
			KeySet:  keySet,
			Storage: createTestStorage(),
		})

		_, err := store.Validate(ctx, token)
		zhtest.AssertErrorIs(t, err, ErrMissingExpiration)
	})

	t.Run("missing exp accepted when expiration validation is disabled", func(t *testing.T) {
		token := sign(t, jwt.NewBuilder().Subject("user123"))
		store := mustTokenStore(t, Config{
			KeySet:                      keySet,
			Storage:                     createTestStorage(),
			DisableExpirationValidation: true,
		})

		_, err := store.Validate(ctx, token)
		zhtest.AssertNoError(t, err)
	})
}

func TestTokenStore_ValidateRequiredClaims(t *testing.T) {
	keySet := createTestKeySet(t)
	store := mustTokenStore(t, Config{
		KeySet:         keySet,
		Storage:        createTestStorage(),
		RequiredClaims: []string{"sub", "iss"},
	})

	ctx := context.Background()

	t.Run("all required claims present", func(t *testing.T) {
		token, err := store.Generate(ctx, map[string]any{
			"sub": "user123",
			"iss": "test-issuer",
		}, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)

		claims, err := store.Validate(ctx, token)
		zhtest.AssertNoError(t, err)
		m, ok := claims.(map[string]any)
		zhtest.AssertTrue(t, ok)
		zhtest.AssertEqual(t, "test-issuer", m["iss"])
	})

	t.Run("missing required claim rejected", func(t *testing.T) {
		token, err := store.Generate(ctx, map[string]any{
			"sub": "user123",
		}, jwtauth.AccessToken, 15*time.Minute)
		zhtest.AssertNoError(t, err)

		_, err = store.Validate(ctx, token)
		zhtest.AssertErrorIs(t, err, ErrMissingRequiredClaim)
		zhtest.AssertContains(t, err.Error(), "iss")
	})
}

func TestTokenStore_GenerateExpiration(t *testing.T) {
	keySet := createTestKeySet(t)
	store := mustTokenStore(t, Config{
		KeySet:  keySet,
		Storage: createTestStorage(),
	})

	ctx := context.Background()

	t.Run("ttl adds exp", func(t *testing.T) {
		token, err := store.Generate(ctx, map[string]any{"sub": "user123"}, jwtauth.AccessToken, time.Hour)
		zhtest.AssertNoError(t, err)
		_, err = store.Validate(ctx, token)
		zhtest.AssertNoError(t, err)
	})

	t.Run("exp claim is preserved without ttl", func(t *testing.T) {
		exp := time.Now().Add(time.Hour)
		token, err := store.Generate(ctx, map[string]any{
			"sub": "user123",
			"exp": exp,
		}, jwtauth.AccessToken, 0)
		zhtest.AssertNoError(t, err)

		claims, err := store.Validate(ctx, token)
		zhtest.AssertNoError(t, err)
		m, ok := claims.(map[string]any)
		zhtest.AssertTrue(t, ok)
		zhtest.AssertEqual(t, exp.Unix(), m["exp"])
	})

	t.Run("no exp and no ttl is rejected", func(t *testing.T) {
		_, err := store.Generate(ctx, map[string]any{"sub": "user123"}, jwtauth.AccessToken, 0)
		zhtest.AssertErrorIs(t, err, ErrMissingExpiration)
	})

	t.Run("invalid exp claim is rejected", func(t *testing.T) {
		_, err := store.Generate(ctx, map[string]any{
			"sub": "user123",
			"exp": "not-a-time",
		}, jwtauth.AccessToken, 0)
		zhtest.AssertError(t, err)
	})
}

func TestTokenStore_GenerateNormalizesCoreClaims(t *testing.T) {
	keySet := createTestKeySet(t)
	store := mustTokenStore(t, Config{
		KeySet:  keySet,
		Storage: createTestStorage(),
	})

	ctx := context.Background()

	t.Run("HS256Claims", func(t *testing.T) {
		token, err := store.Generate(ctx, jwtauth.HS256Claims{
			"sub":  "user123",
			"role": "admin",
		}, jwtauth.AccessToken, time.Hour)
		zhtest.AssertNoError(t, err)

		claims, err := store.Validate(ctx, token)
		zhtest.AssertNoError(t, err)
		m, ok := claims.(map[string]any)
		zhtest.AssertTrue(t, ok)
		zhtest.AssertEqual(t, "admin", m["role"])
	})

	t.Run("custom string-keyed map", func(t *testing.T) {
		type customClaims map[string]any
		token, err := store.Generate(ctx, customClaims{
			"sub":  "user123",
			"role": "admin",
		}, jwtauth.AccessToken, time.Hour)
		zhtest.AssertNoError(t, err)

		claims, err := store.Validate(ctx, token)
		zhtest.AssertNoError(t, err)
		m, ok := claims.(map[string]any)
		zhtest.AssertTrue(t, ok)
		zhtest.AssertEqual(t, "admin", m["role"])
	})
}

func TestTokenStore_RevokeTTL(t *testing.T) {
	keySet := createTestKeySet(t)
	backend := newTestStorage()
	store := mustTokenStore(t, Config{
		KeySet:        keySet,
		Storage:       backend,
		RevocationTTL: time.Hour,
	})

	ctx := context.Background()

	t.Run("claims without exp use the configured TTL", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user-no-exp",
			"sid": "session-no-exp",
		}
		zhtest.AssertNoError(t, store.Revoke(ctx, claims))
		zhtest.AssertEqual(t, time.Hour, backend.ttls["jwt:session:session-no-exp"])
		zhtest.AssertEqual(t, time.Hour, backend.ttls["jwt:token:user-no-exp:session-no-exp"])
	})

	t.Run("claims with exp use the remaining lifetime", func(t *testing.T) {
		claims := map[string]any{
			"sub": "user-exp",
			"exp": time.Now().Add(30 * time.Minute).Unix(),
		}
		zhtest.AssertNoError(t, store.Revoke(ctx, claims))
		ttl := backend.ttls["jwt:token:user-exp:"+strconv.FormatInt(claims["exp"].(int64), 10)]
		zhtest.AssertTrue(t, ttl > 29*time.Minute && ttl <= 30*time.Minute)
	})

	t.Run("expired claims are not stored", func(t *testing.T) {
		before := len(backend.data)
		claims := map[string]any{
			"sub": "user-expired",
			"exp": time.Now().Add(-time.Hour).Unix(),
		}
		zhtest.AssertNoError(t, store.Revoke(ctx, claims))
		zhtest.AssertEqual(t, before, len(backend.data))
	})

	t.Run("default fallback is bounded", func(t *testing.T) {
		defaultStore := mustConcreteTokenStore(t, Config{
			KeySet:  keySet,
			Storage: backend,
		})

		zhtest.AssertEqual(t, 7*24*time.Hour, defaultStore.config.RevocationTTL)
	})
}
