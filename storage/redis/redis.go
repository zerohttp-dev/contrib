package redis

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"go.zerohttp.dev/zerohttp/v2/storage"
)

const (
	defaultLockTTL      = 30 * time.Second
	defaultMaxKeyLength = 512
	minKeyLength        = len("sha256:") + sha256.Size*2
	lockKeyPrefix       = "lock:"
	keyHashPrefix       = "sha256:"
)

// releaseLockScript deletes a lock key only when it still holds the caller's
// token. It makes Unlock a compare-and-delete, so a lease that expired while
// its holder was running cannot release a lock now owned by another caller.
const releaseLockScript = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
end
return 0
`

// Client is the minimal interface for Redis operations used by Storage.
// This interface accepts:
//   - *redis.Client (single-node Redis)
//   - *redis.ClusterClient (Redis Cluster)
//   - redis.UniversalClient (abstract client for any Redis deployment)
//   - Custom mocks for testing
type Client interface {
	Get(ctx context.Context, key string) *redis.StringCmd
	Set(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd
	SetArgs(ctx context.Context, key string, value any, a redis.SetArgs) *redis.StatusCmd
	Del(ctx context.Context, keys ...string) *redis.IntCmd
	Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd
	TTL(ctx context.Context, key string) *redis.DurationCmd
}

// newLockToken returns an opaque token that identifies a lock lease.
func newLockToken() (storage.LockToken, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate lock token: %w", err)
	}
	return storage.LockToken(hex.EncodeToString(buf[:])), nil
}

// Storage implements storage.Storage using Redis as the backend.
// It provides a generic key-value storage layer that can be used as a
// building block for custom Store implementations.
//
// Storage also implements:
//   - storage.Claimer (Claim for atomic set-if-absent)
//   - storage.Locker (Lock/Unlock for distributed locking)
//   - storage.Inspector (TTL for key introspection)
//
// The client can be *redis.Client, *redis.ClusterClient, redis.UniversalClient,
// or any type implementing the Client interface.
type Storage struct {
	client       Client
	keyPrefix    string
	lockTTL      time.Duration
	maxKeyLength int
}

// Config configures a Storage.
type Config struct {
	// KeyPrefix is prepended to all keys. A separator is inserted when the
	// prefix does not already end with a colon. Optional.
	KeyPrefix string
	// LockTTL is the default TTL for distributed locks. Leases are not
	// renewed. A holder that runs longer than the TTL can overlap with another
	// holder, so set the TTL above the longest expected hold time. Negative
	// values are rejected. Default: 30 seconds.
	LockTTL time.Duration
	// MaxKeyLength is the maximum length of a Redis key. Longer keys are
	// replaced by a SHA-256 digest. Defaults to 512. Redis maxmemory-policy,
	// not this store, bounds the total number of keys.
	MaxKeyLength int
}

// DefaultConfig returns the default configuration for Storage.
func DefaultConfig() Config {
	return Config{
		LockTTL:      defaultLockTTL,
		MaxKeyLength: defaultMaxKeyLength,
	}
}

// New creates a new Redis-backed storage adapter.
// The client can be *redis.Client, *redis.ClusterClient, redis.UniversalClient,
// or any type implementing the Client interface. New panics when client is nil,
// when more than one config is passed, or when a config value is invalid.
// The caller owns the client and is responsible for closing it.
func New(client Client, cfg ...Config) *Storage {
	if isNilClient(client) {
		panic("storage/redis: nil client")
	}
	if len(cfg) > 1 {
		panic("storage/redis: at most one config is accepted")
	}

	c := DefaultConfig()
	if len(cfg) == 1 {
		user := cfg[0]
		if user.KeyPrefix != "" {
			c.KeyPrefix = user.KeyPrefix
		}
		if user.LockTTL != 0 {
			if user.LockTTL < 0 {
				panic("storage/redis: LockTTL must not be negative")
			}
			c.LockTTL = user.LockTTL
		}
		if user.MaxKeyLength != 0 {
			if user.MaxKeyLength < minKeyLength {
				panic(fmt.Sprintf("storage/redis: MaxKeyLength must be at least %d", minKeyLength))
			}
			c.MaxKeyLength = user.MaxKeyLength
		}
	}

	return &Storage{
		client:       client,
		keyPrefix:    c.KeyPrefix,
		lockTTL:      c.LockTTL,
		maxKeyLength: c.MaxKeyLength,
	}
}

// isNilClient reports whether client is nil or a typed nil pointer.
func isNilClient(client Client) bool {
	if client == nil {
		return true
	}
	v := reflect.ValueOf(client)
	return v.Kind() == reflect.Pointer && v.IsNil()
}

// joinPrefix joins prefix and key with exactly one colon.
func joinPrefix(prefix, key string) string {
	if prefix == "" {
		return key
	}
	if strings.HasSuffix(prefix, ":") {
		return prefix + key
	}
	return prefix + ":" + key
}

// hashKey returns the hex-encoded SHA-256 digest of key.
func hashKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

// capKey replaces a key longer than max with a SHA-256 digest.
func capKey(key string, max int) string {
	if max <= 0 || len(key) <= max {
		return key
	}
	hashed := keyHashPrefix + hashKey(key)
	if len(hashed) > max {
		return hashed[:max]
	}
	return hashed
}

// makeKey creates a Redis key with optional prefix.
func (s *Storage) makeKey(key string) string {
	return capKey(joinPrefix(s.keyPrefix, key), s.maxKeyLength)
}

// makeLockKey creates the lock key for a given storage key. Lock keys live in
// a reserved "lock:" namespace and hash the data key, so a data key cannot
// collide with the lock for another key unless it matches the reserved prefix
// and the hash exactly.
func (s *Storage) makeLockKey(key string) string {
	return capKey(joinPrefix(s.keyPrefix, lockKeyPrefix+hashKey(key)), s.maxKeyLength)
}

// Get retrieves a value by key from Redis.
// Returns the value, true if found, and any error.
// If not found, returns nil, false, nil error.
func (s *Storage) Get(ctx context.Context, key string) ([]byte, bool, error) {
	data, err := s.client.Get(ctx, s.makeKey(key)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return data, true, nil
}

// Set stores a value with the given TTL. A zero TTL stores the value without
// expiry; a negative TTL is rejected.
// Returns an error if the operation fails.
func (s *Storage) Set(ctx context.Context, key string, val []byte, ttl time.Duration) error {
	if ttl < 0 {
		return fmt.Errorf("storage/redis: negative TTL %v", ttl)
	}
	return s.client.Set(ctx, s.makeKey(key), val, ttl).Err()
}

// Delete removes a key from Redis.
// Returns an error if the operation fails.
func (s *Storage) Delete(ctx context.Context, key string) error {
	return s.client.Del(ctx, s.makeKey(key)).Err()
}

// Claim stores a value only when the key does not already exist, using Redis
// SET NX. It returns true when this caller created the key and false when the
// key already existed. This implements the storage.Claimer interface.
func (s *Storage) Claim(ctx context.Context, key string, val []byte, ttl time.Duration) (bool, error) {
	if ttl < 0 {
		return false, fmt.Errorf("storage/redis: negative TTL %v", ttl)
	}
	_, err := s.client.SetArgs(ctx, s.makeKey(key), val, redis.SetArgs{
		Mode: "NX",
		TTL:  ttl,
	}).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// Lock acquires an exclusive lease for the given key using Redis SET NX. It
// stores a unique token as the lock value and returns that token to the caller. A non-positive ttl uses the configured LockTTL (default 30 seconds).
// The lease is fixed and is not renewed, so an operation that runs longer than
// the TTL can overlap with a new holder; choose a TTL above the longest
// expected operation.
// This implements the storage.Locker interface.
func (s *Storage) Lock(ctx context.Context, key string, ttl time.Duration) (storage.LockToken, bool, error) {
	if ttl <= 0 {
		ttl = s.lockTTL
	}

	token, err := newLockToken()
	if err != nil {
		return "", false, err
	}

	lockKey := s.makeLockKey(key)
	_, err = s.client.SetArgs(ctx, lockKey, string(token), redis.SetArgs{
		Mode: "NX",
		TTL:  ttl,
	}).Result()
	if errors.Is(err, redis.Nil) {
		// Key already exists - lock not acquired
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	// Lock acquired
	return token, true, nil
}

// Unlock releases the lease for the given key only if token matches the value
// stored by Lock. It returns storage.ErrLockNotHeld when the token is stale,
// for example after the TTL expired and another caller acquired the lock.
// Compare-and-delete keeps a stale holder from releasing a newer lease; it
// does not prevent the overlap that a missing lease renewal allows.
// This implements the storage.Locker interface.
func (s *Storage) Unlock(ctx context.Context, key string, token storage.LockToken) error {
	lockKey := s.makeLockKey(key)
	released, err := s.client.Eval(ctx, releaseLockScript, []string{lockKey}, string(token)).Int64()
	if err != nil {
		return err
	}
	if released == 0 {
		return storage.ErrLockNotHeld
	}
	return nil
}

// TTL returns the remaining time-to-live for a key.
// Returns 0 if the key does not exist or has no TTL.
// This implements the storage.Inspector interface.
func (s *Storage) TTL(ctx context.Context, key string) (time.Duration, error) {
	ttl, err := s.client.TTL(ctx, s.makeKey(key)).Result()
	if err != nil {
		return 0, err
	}
	// Redis returns -1 for keys that exist but have no TTL, -2 for non-existent keys
	if ttl < 0 {
		return 0, nil
	}
	return ttl, nil
}

// Close releases resources associated with the storage. The caller owns the
// Redis client, so Close does not close it.
func (s *Storage) Close() error {
	return nil
}

// compile-time interface checks
var (
	_ storage.Storage   = (*Storage)(nil)
	_ storage.Claimer   = (*Storage)(nil)
	_ storage.Locker    = (*Storage)(nil)
	_ storage.Inspector = (*Storage)(nil)
)
