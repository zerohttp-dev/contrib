package jwtauth

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v3/jwa"
	"github.com/lestrrat-go/jwx/v3/jwk"

	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()

	zhtest.AssertEqual(t, jwa.HS256(), cfg.Algorithm)
	zhtest.AssertTrue(t, cfg.ValidateExpiration)
	zhtest.AssertTrue(t, cfg.ValidateNotBefore)
	zhtest.AssertEqual(t, 7*24*time.Hour, cfg.RevocationTTL)
	zhtest.AssertNotNil(t, cfg.TokenKeyFunc)
	zhtest.AssertNotNil(t, cfg.KeySelector)
	zhtest.AssertNil(t, cfg.KeySet)
	zhtest.AssertNil(t, cfg.Storage)
}

func TestDefaultTokenKeyFunc(t *testing.T) {
	tests := []struct {
		name     string
		claims   map[string]any
		expected string
	}{
		{
			name:     "empty claims returns empty key",
			claims:   map[string]any{},
			expected: "",
		},
		{
			name:     "only sub claim returns empty key",
			claims:   map[string]any{"sub": "user123"},
			expected: "",
		},
		{
			name:     "jti takes precedence over sid and exp",
			claims:   map[string]any{"sub": "user123", "jti": "abc123", "sid": "session456", "exp": int64(1234567890)},
			expected: "user123:abc123",
		},
		{
			name:     "sid used when jti missing",
			claims:   map[string]any{"sub": "user123", "sid": "session456", "exp": int64(1234567890)},
			expected: "user123:session456",
		},
		{
			name:     "exp used when jti and sid missing",
			claims:   map[string]any{"sub": "user123", "exp": int64(1234567890)},
			expected: "user123:1234567890",
		},
		{
			name:     "exp as float64",
			claims:   map[string]any{"sub": "user123", "exp": float64(1234567890)},
			expected: "user123:1234567890",
		},
		{
			name:     "exp as int",
			claims:   map[string]any{"sub": "user123", "exp": int(1234567890)},
			expected: "user123:1234567890",
		},
		{
			name:     "exp as json.Number",
			claims:   map[string]any{"sub": "user123", "exp": json.Number("1234567890")},
			expected: "user123:1234567890",
		},
		{
			name:     "empty jti falls back to sid",
			claims:   map[string]any{"sub": "user123", "jti": "", "sid": "session456"},
			expected: "user123:session456",
		},
		{
			name:     "empty sid falls back to exp",
			claims:   map[string]any{"sub": "user123", "sid": "", "exp": int64(1234567890)},
			expected: "user123:1234567890",
		},
		{
			name:     "both jti and sid empty falls back to exp",
			claims:   map[string]any{"sub": "user123", "jti": "", "sid": "", "exp": int64(1234567890)},
			expected: "user123:1234567890",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := defaultTokenKeyFunc(tt.claims)
			zhtest.AssertEqual(t, tt.expected, result)
		})
	}
}

func TestDefaultKeySelector(t *testing.T) {
	t.Run("returns first key from set", func(t *testing.T) {
		rawKey := []byte("test-key-at-least-32-bytes-long!")
		key, err := jwk.Import(rawKey)
		zhtest.AssertNoError(t, err)

		keySet := jwk.NewSet()
		err = keySet.AddKey(key)
		zhtest.AssertNoError(t, err)

		result, err := defaultKeySelector(keySet, "", nil)
		zhtest.AssertNoError(t, err)
		zhtest.AssertEqual(t, key, result)
	})

	t.Run("returns error for empty key set", func(t *testing.T) {
		emptySet := jwk.NewSet()

		result, err := defaultKeySelector(emptySet, "", nil)
		zhtest.AssertError(t, err)
		zhtest.AssertEqual(t, ErrNoKeys, err)
		zhtest.AssertNil(t, result)
	})

	t.Run("returns first key when multiple keys exist", func(t *testing.T) {
		rawKey1 := []byte("first-key-at-least-32-bytes-long!")
		key1, err := jwk.Import(rawKey1)
		zhtest.AssertNoError(t, err)
		err = key1.Set(jwk.KeyIDKey, "key1")
		zhtest.AssertNoError(t, err)

		rawKey2 := []byte("second-key-at-least-32-bytes-long")
		key2, err := jwk.Import(rawKey2)
		zhtest.AssertNoError(t, err)
		err = key2.Set(jwk.KeyIDKey, "key2")
		zhtest.AssertNoError(t, err)

		keySet := jwk.NewSet()
		err = keySet.AddKey(key1)
		zhtest.AssertNoError(t, err)
		err = keySet.AddKey(key2)
		zhtest.AssertNoError(t, err)

		result, err := defaultKeySelector(keySet, "", nil)
		zhtest.AssertNoError(t, err)
		zhtest.AssertEqual(t, key1, result)
	})

	t.Run("selects key by kid", func(t *testing.T) {
		key1, err := jwk.Import([]byte("first-key-at-least-32-bytes-long!"))
		zhtest.AssertNoError(t, err)
		err = key1.Set(jwk.KeyIDKey, "key1")
		zhtest.AssertNoError(t, err)

		key2, err := jwk.Import([]byte("second-key-at-least-32-bytes-long"))
		zhtest.AssertNoError(t, err)
		err = key2.Set(jwk.KeyIDKey, "key2")
		zhtest.AssertNoError(t, err)

		keySet := jwk.NewSet()
		zhtest.AssertNoError(t, keySet.AddKey(key1))
		zhtest.AssertNoError(t, keySet.AddKey(key2))

		result, err := defaultKeySelector(keySet, "key2", nil)
		zhtest.AssertNoError(t, err)
		zhtest.AssertEqual(t, key2, result)
	})

	t.Run("returns error for unknown kid", func(t *testing.T) {
		key, err := jwk.Import([]byte("test-key-at-least-32-bytes-long!"))
		zhtest.AssertNoError(t, err)
		err = key.Set(jwk.KeyIDKey, "key1")
		zhtest.AssertNoError(t, err)

		keySet := jwk.NewSet()
		zhtest.AssertNoError(t, keySet.AddKey(key))

		result, err := defaultKeySelector(keySet, "missing", nil)
		zhtest.AssertError(t, err)
		zhtest.AssertErrorIs(t, err, ErrKeyNotFound)
		zhtest.AssertNil(t, result)
	})
}
