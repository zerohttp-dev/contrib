// Package jwtauth provides a lestrrat-go/jwx implementation of the zerohttp
// JWT middleware's Store interface, including validation, signing, revocation,
// and atomic refresh token consumption. Import it as jwxjwtauth to distinguish
// it from the core jwtauth package.
//
// The storage backend is any storage.Storage implementation that also
// implements storage.Claimer. Use storage/redis for production revocation and
// atomic claims. NewTokenStore returns an error when the backend cannot claim
// keys, so the returned store always implements jwtauth.Consumer. The caller
// owns the storage and the Redis client; the store's Close does not close them,
// so the same backend can be shared with cache, idempotency, and other
// middleware.
//
// # Differences from the core HS256 store
//
// Validation requires an exp claim by default and enforces Config.RequiredClaims.
// Generated tokens also require exp, either from the ttl or from the claims.
// Issuer and audience are validated whenever Config.Issuer or Config.Audience
// is set; use DisableIssuerValidation or DisableAudienceValidation to opt out.
// ClockSkew extends the exp and nbf checks and allows an iat up to that far in
// the future.
//
// Claims are normalized to map[string]any. map[string]any, jwtauth.HS256Claims,
// and other string-keyed map types are accepted. Validation failures return
// exported sentinel errors such as ErrTokenExpired and ErrInvalidIssuer, so
// callers can distinguish an authentication failure from a storage outage with
// errors.Is.
//
// Revocation keys use the StorageAdapter prefix ("jwt" by default), producing
// keys such as "jwt:token:<sub>:<jti>" and "jwt:session:<sid>". Revocation
// markers are bounded by the token's remaining lifetime, with
// Config.RevocationTTL used when claims have no exp.
//
// Revoke revokes both the token and, when a sid is present, the whole session.
// Consume claims only the token identified by the claims, matching the core
// Consumer contract; a revoked session still makes Consume return false.
//
// KeySet may be a static jwk.Set, or KeySetFunc may return a refreshed set for
// each operation, for example from a jwk.Cache backed by a JWKS endpoint. The
// default KeySelector skips keys whose use or key_ops mark them for
// encryption, and rejects a selected key whose alg conflicts with Config.
// Algorithm.
package jwtauth
