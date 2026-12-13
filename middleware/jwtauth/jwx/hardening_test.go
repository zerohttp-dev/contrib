package jwtauth

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v3/jwa"
	"github.com/lestrrat-go/jwx/v3/jwk"
	"github.com/lestrrat-go/jwx/v3/jwt"

	"go.zerohttp.dev/zerohttp/v2/middleware/jwtauth"
	"go.zerohttp.dev/zerohttp/v2/storage"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func signTestToken(t *testing.T, key jwk.Key, builder *jwt.Builder) string {
	t.Helper()
	token, err := builder.Build()
	zhtest.AssertNoError(t, err)
	signed, err := jwt.Sign(token, jwt.WithKey(jwa.HS256(), key))
	zhtest.AssertNoError(t, err)
	return string(signed)
}

func TestGenerate_RejectsInvalidStandardClaimTypes(t *testing.T) {
	store := NewTokenStore(Config{
		KeySet:  createTestKeySet(t),
		Storage: createTestStorage(),
	})
	ctx := context.Background()

	tests := []struct {
		name   string
		claims map[string]any
		want   string
	}{
		{name: "sub", claims: map[string]any{"sub": 123}, want: "invalid sub claim"},
		{name: "iss", claims: map[string]any{"iss": 123}, want: "invalid iss claim"},
		{name: "aud type", claims: map[string]any{"aud": 123}, want: "invalid aud claim"},
		{name: "aud element", claims: map[string]any{"aud": []any{"ok", 1}}, want: "invalid aud claim element"},
		{name: "iat", claims: map[string]any{"iat": "now"}, want: "invalid iat claim"},
		{name: "nbf", claims: map[string]any{"nbf": "now"}, want: "invalid nbf claim"},
		{name: "jti", claims: map[string]any{"jti": 123}, want: "invalid jti claim"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := store.Generate(ctx, tt.claims, jwtauth.AccessToken, time.Hour)
			zhtest.AssertErrorContains(t, err, tt.want)
		})
	}
}

func TestKeySelector_ReceivesClaims(t *testing.T) {
	key := createKeyWithID(t, "selector-secret-key-at-least-32-bytes!", "key1")
	keySet := jwk.NewSet()
	zhtest.AssertNoError(t, keySet.AddKey(key))

	var generated, validated map[string]any
	var calls atomic.Int32
	store := NewTokenStore(Config{
		KeySet:  keySet,
		Storage: createTestStorage(),
		KeySelector: func(_ jwk.Set, _ string, claims map[string]any) (jwk.Key, error) {
			if calls.Add(1) == 1 {
				generated = claims
			} else {
				validated = claims
			}
			return key, nil
		},
	})
	ctx := context.Background()

	token, err := store.Generate(ctx, map[string]any{"sub": "user123", "tenant": "acme"}, jwtauth.AccessToken, time.Hour)
	zhtest.AssertNoError(t, err)
	zhtest.AssertEqual(t, "acme", generated["tenant"])

	_, err = store.Validate(ctx, token)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, validated == nil)
}

func TestIssuerAudienceValidationDefaults(t *testing.T) {
	keySet := createTestKeySet(t)
	key, ok := keySet.Key(0)
	zhtest.AssertTrue(t, ok)
	ctx := context.Background()

	store := NewTokenStore(Config{
		KeySet:   keySet,
		Storage:  createTestStorage(),
		Issuer:   "issuer-a",
		Audience: "audience-a",
	})

	wrongIssuer := signTestToken(t, key, jwt.NewBuilder().
		Subject("user123").
		Issuer("issuer-b").
		Audience([]string{"audience-a"}).
		Expiration(time.Now().Add(time.Hour)))
	_, err := store.Validate(ctx, wrongIssuer)
	zhtest.AssertErrorIs(t, err, ErrInvalidIssuer)

	wrongAudience := signTestToken(t, key, jwt.NewBuilder().
		Subject("user123").
		Issuer("issuer-a").
		Audience([]string{"audience-b"}).
		Expiration(time.Now().Add(time.Hour)))
	_, err = store.Validate(ctx, wrongAudience)
	zhtest.AssertErrorIs(t, err, ErrInvalidAudience)

	disabled := NewTokenStore(Config{
		KeySet:                    keySet,
		Storage:                   createTestStorage(),
		Issuer:                    "issuer-a",
		Audience:                  "audience-a",
		DisableIssuerValidation:   true,
		DisableAudienceValidation: true,
	})
	_, err = disabled.Validate(ctx, wrongIssuer)
	zhtest.AssertNoError(t, err)

	zhtest.AssertPanic(t, func() {
		NewTokenStore(Config{KeySet: keySet, Storage: createTestStorage(), ValidateIssuer: true})
	})
	zhtest.AssertPanic(t, func() {
		NewTokenStore(Config{KeySet: keySet, Storage: createTestStorage(), ValidateAudience: true})
	})
}

func TestValidateTimes_ClockSkewAndIssuedAt(t *testing.T) {
	key := createKeyWithID(t, "skew-secret-key-at-least-32-bytes!!!", "key1")
	keySet := jwk.NewSet()
	zhtest.AssertNoError(t, keySet.AddKey(key))
	ctx := context.Background()

	expired := signTestToken(t, key, jwt.NewBuilder().
		Subject("user123").
		Expiration(time.Now().Add(-30*time.Second)))
	store := NewTokenStore(Config{
		KeySet:    keySet,
		Storage:   createTestStorage(),
		ClockSkew: time.Minute,
	})
	_, err := store.Validate(ctx, expired)
	zhtest.AssertNoError(t, err)

	tooOld := signTestToken(t, key, jwt.NewBuilder().
		Subject("user123").
		Expiration(time.Now().Add(-2*time.Minute)))
	_, err = store.Validate(ctx, tooOld)
	zhtest.AssertErrorIs(t, err, ErrTokenExpired)

	futureIssued := signTestToken(t, key, jwt.NewBuilder().
		Subject("user123").
		IssuedAt(time.Now().Add(time.Hour)).
		Expiration(time.Now().Add(2*time.Hour)))
	_, err = store.Validate(ctx, futureIssued)
	zhtest.AssertErrorIs(t, err, ErrTokenIssuedInFuture)

	withinSkew := signTestToken(t, key, jwt.NewBuilder().
		Subject("user123").
		IssuedAt(time.Now().Add(30*time.Second)).
		Expiration(time.Now().Add(2*time.Hour)))
	_, err = store.Validate(ctx, withinSkew)
	zhtest.AssertNoError(t, err)
}

func TestKeySetFunc(t *testing.T) {
	key := createKeyWithID(t, "dynamic-secret-key-at-least-32-bytes!", "key1")
	keySet := jwk.NewSet()
	zhtest.AssertNoError(t, keySet.AddKey(key))
	var calls atomic.Int32

	store := NewTokenStore(Config{
		KeySetFunc: func(context.Context) (jwk.Set, error) {
			calls.Add(1)
			return keySet, nil
		},
		Storage: createTestStorage(),
	})
	ctx := context.Background()

	token, err := store.Generate(ctx, map[string]any{"sub": "user123"}, jwtauth.AccessToken, time.Hour)
	zhtest.AssertNoError(t, err)
	_, err = store.Validate(ctx, token)
	zhtest.AssertNoError(t, err)
	zhtest.AssertEqual(t, int32(2), calls.Load())

	failing := NewTokenStore(Config{
		KeySetFunc: func(context.Context) (jwk.Set, error) {
			return nil, errors.New("jwks unavailable")
		},
		Storage: createTestStorage(),
	})
	_, err = failing.Validate(ctx, token)
	zhtest.AssertErrorContains(t, err, "failed to load key set")

	empty := NewTokenStore(Config{
		KeySetFunc: func(context.Context) (jwk.Set, error) {
			return jwk.NewSet(), nil
		},
		Storage: createTestStorage(),
	})
	_, err = empty.Validate(ctx, token)
	zhtest.AssertErrorIs(t, err, ErrNoKeys)
}

func TestDefaultKeySelector_FiltersNonSigningKeys(t *testing.T) {
	signing := createKeyWithID(t, "signing-key-at-least-32-bytes-long!!!", "signing")
	zhtest.AssertNoError(t, signing.Set(jwk.KeyUsageKey, "sig"))

	encryption := createKeyWithID(t, "encrypt-key-at-least-32-bytes-long!!!", "encryption")
	zhtest.AssertNoError(t, encryption.Set(jwk.KeyUsageKey, "enc"))

	keySet := jwk.NewSet()
	zhtest.AssertNoError(t, keySet.AddKey(encryption))
	zhtest.AssertNoError(t, keySet.AddKey(signing))

	selected, err := defaultKeySelector(keySet, "", nil)
	zhtest.AssertNoError(t, err)
	zhtest.AssertEqual(t, signing, selected)

	_, err = defaultKeySelector(keySet, "encryption", nil)
	zhtest.AssertErrorIs(t, err, ErrKeyNotFound)

	verifyOnly := createKeyWithID(t, "verify-key-at-least-32-bytes-long!!!!", "verify")
	zhtest.AssertNoError(t, verifyOnly.Set(jwk.KeyOpsKey, jwk.KeyOperationList{jwk.KeyOpVerify}))
	keySet = jwk.NewSet()
	zhtest.AssertNoError(t, keySet.AddKey(verifyOnly))
	selected, err = defaultKeySelector(keySet, "", nil)
	zhtest.AssertNoError(t, err)
	zhtest.AssertEqual(t, verifyOnly, selected)
}

func TestSelectKey_RejectsAlgorithmMismatch(t *testing.T) {
	key := createKeyWithID(t, "mismatch-key-at-least-32-bytes-long!", "key1")
	zhtest.AssertNoError(t, key.Set(jwk.AlgorithmKey, jwa.RS256()))
	keySet := jwk.NewSet()
	zhtest.AssertNoError(t, keySet.AddKey(key))

	store := NewTokenStore(Config{
		KeySet:    keySet,
		Algorithm: jwa.HS256(),
		Storage:   createTestStorage(),
	})
	_, err := store.Generate(context.Background(), map[string]any{"sub": "user123"}, jwtauth.AccessToken, time.Hour)
	zhtest.AssertErrorIs(t, err, ErrKeyAlgorithmMismatch)
}

type closeTrackingStorage struct {
	storage.Storage
	closes atomic.Int32
}

func (s *closeTrackingStorage) Close() error {
	s.closes.Add(1)
	return nil
}

func TestClose_DoesNotCloseBorrowedStorage(t *testing.T) {
	tracker := &closeTrackingStorage{Storage: createTestStorage()}
	store := NewTokenStore(Config{
		KeySet:  createTestKeySet(t),
		Storage: tracker,
	})
	zhtest.AssertNoError(t, store.Close())
	zhtest.AssertEqual(t, int32(0), tracker.closes.Load())

	adapter := NewStorageAdapter(tracker)
	zhtest.AssertNoError(t, adapter.Close())
	zhtest.AssertEqual(t, int32(0), tracker.closes.Load())
}

func TestConsume_UnlocksBeforeReturn(t *testing.T) {
	backend := newAtomicTestStorage()
	store := NewAtomicTokenStore(Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"exp": float64(time.Now().Add(time.Hour).Unix()),
	}

	consumed, err := store.Consume(context.Background(), claims)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, consumed)
	// Deferred unlock runs before Consume returns to the caller.
	assertNoLocks(t, backend)
}
