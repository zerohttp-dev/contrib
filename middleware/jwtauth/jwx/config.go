package jwtauth

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/lestrrat-go/jwx/v3/jwa"
	"github.com/lestrrat-go/jwx/v3/jwk"

	"go.zerohttp.dev/zerohttp/v2/storage"
)

// Config configures the JWT authentication middleware.
//
// This provides a high-level configuration for the jwx-based JWT middleware.
// For most use cases, you only need to provide:
//   - KeySet: The JWK set containing keys for validation (and optionally signing)
//   - Storage: The storage implementation for token revocation
//
// Example usage:
//
//	cfg := jwtauth.Config{
//	    KeySet:  keySet,       // From jwk.Fetch() or jwk.Import()
//	    Storage: redisStorage, // See the package docs for the Redis adapter
//	}
//	store, err := jwtauth.NewTokenStore(cfg)
//	if err != nil {
//	    log.Fatal(err)
//	}
type Config struct {
	// KeySet is the JWK set used for token validation and signing. Required
	// unless KeySetFunc is set. Use jwk.Import() for a static key, or
	// KeySetFunc with a jwk.Cache for a JWKS endpoint.
	//
	// A static jwk.Fetch() result is a snapshot: rotating or expiring keys are
	// not picked up. For remote key sets, use KeySetFunc with jwk.Cache and an
	// HTTP client that has a timeout, for example:
	//
	//	httpClient := &http.Client{Timeout: 10 * time.Second}
	//	cache, _ := jwk.NewCache(ctx, httprc.NewClient(httprc.WithHTTPClient(httpClient)))
	//	_ = cache.Register(ctx, jwksURL, jwk.WithHTTPClient(httpClient))
	//	cfg.KeySetFunc = func(ctx context.Context) (jwk.Set, error) {
	//	    return cache.Lookup(ctx, jwksURL)
	//	}
	//
	// The exact jwk.Cache construction follows the jwx version in use.
	KeySet jwk.Set

	// KeySetFunc returns the JWK set used for validation and signing. It is
	// called for each Validate and Generate, so a jwk.Cache can supply
	// refreshed keys without recreating the store. When set, it takes
	// precedence over KeySet and KeySet may be nil. The context passed to
	// Validate is used; use a bounded context and an HTTP client timeout for
	// remote key sets.
	KeySetFunc func(ctx context.Context) (jwk.Set, error)

	// Storage is the storage backend for token revocation.
	// Required. Use redisstorage.New() for production, or any
	// implementation of the storage.Storage interface (e.g. an in-memory
	// stub for tests). The storage is wrapped internally by StorageAdapter.
	//
	// Storage must implement storage.Claimer for atomic refresh token
	// consumption. NewTokenStore returns jwtauth.ErrAtomicConsumeNotSupported
	// when it does not.
	Storage storage.Storage

	// Algorithm specifies the JWT signing algorithm.
	// Default: jwa.HS256() (for symmetric keys)
	// Common values: HS256, HS384, HS512, RS256, RS384, RS512, ES256, ES384, ES512, EdDSA
	Algorithm jwa.SignatureAlgorithm

	// Issuer is the expected issuer (iss claim). When set, tokens must carry
	// this issuer unless DisableIssuerValidation is true. Optional.
	Issuer string

	// Audience is the expected audience (aud claim). When set, tokens must
	// include this audience unless DisableAudienceValidation is true.
	// Optional.
	Audience string

	// RequiredClaims are claims that MUST be present in the token.
	// Validation fails if any are missing.
	// Default: [] (no required claims)
	RequiredClaims []string

	// ValidateIssuer is deprecated and ignored. Issuer validation is enabled
	// whenever Issuer is set; use DisableIssuerValidation to opt out. Setting
	// ValidateIssuer with an empty Issuer makes NewTokenStore return
	// ErrIssuerRequired so a missing value cannot silently disable the check.
	ValidateIssuer bool

	// ValidateAudience is deprecated and ignored. Audience validation is
	// enabled whenever Audience is set; use DisableAudienceValidation to opt
	// out. Setting ValidateAudience with an empty Audience makes NewTokenStore
	// return ErrAudienceRequired so a missing value cannot silently disable the
	// check.
	ValidateAudience bool

	// DisableIssuerValidation turns off issuer validation even when Issuer is
	// set. Default: false.
	DisableIssuerValidation bool

	// DisableAudienceValidation turns off audience validation even when
	// Audience is set. Default: false.
	DisableAudienceValidation bool

	// ValidateExpiration is deprecated and ignored. Expiration is validated by
	// default; use DisableExpirationValidation to turn it off.
	ValidateExpiration bool

	// ValidateNotBefore is deprecated and ignored. "Not before" is validated by
	// default; use DisableNotBeforeValidation to turn it off.
	ValidateNotBefore bool

	// DisableExpirationValidation turns off expiration validation.
	// Default: false (expiration is validated)
	DisableExpirationValidation bool

	// DisableNotBeforeValidation turns off "not before" validation.
	// Default: false ("not before" is validated)
	DisableNotBeforeValidation bool

	// ClockSkew tolerates clock differences between the token issuer and this
	// server. It extends the expiration and not-before checks and allows an
	// issued-at time up to ClockSkew in the future. Zero means no tolerance.
	// Default: 0.
	ClockSkew time.Duration

	// RevocationTTL bounds a revocation marker when the token has no usable
	// exp claim. Tokens with an exp claim are revoked for their remaining
	// lifetime, and already-expired tokens are not stored. This also covers
	// sessions revoked with claims that have no exp.
	// Default: 7 days (the core refresh token default)
	RevocationTTL time.Duration

	// TokenKeyFunc generates the storage key for a token from its claims.
	// Default uses the following precedence:
	//
	//  1. "sub:jti", preferred, JWT ID (RFC 7519 §4.1.7)
	//  2. "sub:sid", fallback if jti is absent, session ID claim
	//  3. "sub:exp", last resort; collision-prone for tokens issued within the same second
	//
	// Override this if your tokens use a different unique identifier scheme.
	//
	// Example:
	//
	//	TokenKeyFunc: func(claims map[string]any) string {
	//	    jti, _ := claims["jti"].(string)
	//	    sub, _ := claims["sub"].(string)
	//	    return sub + ":" + jti
	//	}
	TokenKeyFunc func(claims map[string]any) string

	// KeySelector selects the key to use for signing or validation.
	//
	// kid is the "kid" (key ID) from the JWS header of the token being
	// validated. It is empty when the token has no kid, and also when a token
	// is being generated. claims are the claims being signed during Generate
	// and nil during Validate, because the claims are not authenticated until
	// after signature verification. Use kid or claims to choose a per-tenant
	// signing key; for validation, choose the key set per tenant or rely on
	// kid.
	//
	// The default selects a key whose kid matches, falling back to the first
	// suitable key when kid is empty. It skips keys whose use is not "sig" and
	// keys whose key_ops excludes both sign and verify. The selected key's alg,
	// when present, must match Algorithm.
	//
	// Customize this for multi-key scenarios, e.g. to choose a signing key per
	// tenant:
	//
	//	KeySelector: func(keySet jwk.Set, kid string, claims map[string]any) (jwk.Key, error) {
	//	    if tenant, _ := claims["tenant"].(string); tenant != "" {
	//	        if key, ok := keySet.LookupKeyID(tenant); ok {
	//	            return key, nil
	//	        }
	//	    }
	//	    if kid != "" {
	//	        if key, ok := keySet.LookupKeyID(kid); ok {
	//	            return key, nil
	//	        }
	//	    }
	//	    key, ok := keySet.Key(0)
	//	    if !ok {
	//	        return nil, ErrNoKeys
	//	    }
	//	    return key, nil
	//	}
	KeySelector func(keySet jwk.Set, kid string, claims map[string]any) (jwk.Key, error)
}

// DefaultConfig returns a Config with sensible defaults.
func DefaultConfig() Config {
	return Config{
		Algorithm:          jwa.HS256(),
		ValidateExpiration: true,
		ValidateNotBefore:  true,
		RevocationTTL:      7 * 24 * time.Hour,
		TokenKeyFunc:       defaultTokenKeyFunc,
		KeySelector:        defaultKeySelector,
	}
}

// defaultTokenKeyFunc generates a storage key from JWT claims using
// "sub:jti", falling back to "sub:sid", then "sub:exp".
func defaultTokenKeyFunc(claims map[string]any) string {
	sub, _ := claims["sub"].(string)

	if jti, ok := claims["jti"].(string); ok && jti != "" {
		return sub + ":" + jti
	}

	// fallback: jti missing, use sid
	if sid, ok := claims["sid"].(string); ok && sid != "" {
		return sub + ":" + sid
	}

	// last resort: exp (collision-prone but better than panicking). Return an
	// empty key when there is no usable expiration so callers treat the token
	// as non-consumable instead of collapsing tokens onto "sub:0".
	exp, ok := claimExpiration(claims)
	if !ok {
		return ""
	}
	return sub + ":" + strconv.FormatInt(exp.Unix(), 10)
}

// defaultKeySelector selects the key matching kid, or the first suitable key in
// the set when the token has no kid.
func defaultKeySelector(keySet jwk.Set, kid string, _ map[string]any) (jwk.Key, error) {
	if keySet.Len() == 0 {
		return nil, ErrNoKeys
	}

	if kid != "" {
		key, ok := keySet.LookupKeyID(kid)
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrKeyNotFound, kid)
		}
		if !signingKey(key) {
			return nil, fmt.Errorf("%w: %q is not a signing key", ErrKeyNotFound, kid)
		}
		return key, nil
	}

	for i := range keySet.Len() {
		key, ok := keySet.Key(i)
		if !ok {
			continue
		}
		if signingKey(key) {
			return key, nil
		}
	}
	return nil, ErrKeyNotFound
}

// signingKey reports whether key may be used for signing or verification. Keys
// without use or key_ops are accepted because those fields are optional.
func signingKey(key jwk.Key) bool {
	if use, ok := key.KeyUsage(); ok && use != "" && use != "sig" {
		return false
	}
	if ops, ok := key.KeyOps(); ok && len(ops) > 0 {
		for _, op := range ops {
			if op == "sign" || op == "verify" {
				return true
			}
		}
		return false
	}
	return true
}
