package redis

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"go.zerohttp.dev/zerohttp/v2/middleware/idempotency"
	"go.zerohttp.dev/zerohttp/v2/storage"
)

const (
	defaultLockTTL      = 30 * time.Second
	defaultKeyPrefix    = "zerohttp:idempotency:"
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

// Client is the interface for Redis operations used by Store.
// This interface allows for mocking in tests and accepts:
//   - *redis.Client (single-node Redis)
//   - *redis.ClusterClient (Redis Cluster)
//   - redis.UniversalClient (abstract client for any Redis deployment)
type Client interface {
	Get(ctx context.Context, key string) *redis.StringCmd
	Set(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd
	SetArgs(ctx context.Context, key string, value any, a redis.SetArgs) *redis.StatusCmd
	Del(ctx context.Context, keys ...string) *redis.IntCmd
	Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd
}

// newLockToken returns an opaque token that identifies a lock lease.
func newLockToken() (storage.LockToken, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate lock token: %w", err)
	}
	return storage.LockToken(hex.EncodeToString(buf[:])), nil
}

// Config configures the Store.
type Config struct {
	// KeyPrefix is the prefix for idempotency keys. A separator is inserted
	// when the prefix does not already end with a colon. It covers both stored
	// records and lock keys. The default is shared by all applications using
	// the same Redis database, so set an application-specific value when Redis
	// is shared. Default: "zerohttp:idempotency:".
	KeyPrefix string

	// NoPrefix disables the default namespace. Use it when keys must not be
	// prefixed, for example when the Redis client already selects a database.
	NoPrefix bool

	// LockTTL is the TTL for distributed locks. Leases are not renewed, so a
	// request handler that runs longer than the TTL can overlap with another
	// instance processing the same key. Set the TTL above the longest expected
	// handler duration. Negative values are rejected. Default: 30s.
	LockTTL time.Duration

	// MaxKeyLength is the maximum length of a Redis key. Longer keys are
	// replaced by a SHA-256 digest. Defaults to 512. Redis maxmemory-policy,
	// not this store, bounds the total number of keys.
	MaxKeyLength int
}

// DefaultConfig returns the default configuration for Store.
func DefaultConfig() Config {
	return Config{
		KeyPrefix:    defaultKeyPrefix,
		LockTTL:      defaultLockTTL,
		MaxKeyLength: defaultMaxKeyLength,
	}
}

// Store implements idempotency.Store using Redis for distributed
// idempotency across multiple server instances.
type Store struct {
	client       Client
	keyPrefix    string
	lockTTL      time.Duration
	maxKeyLength int
}

// New creates a new Redis-backed idempotency store.
// This allows idempotency to work across multiple server instances.
// The client can be *redis.Client, *redis.ClusterClient, redis.UniversalClient, or any type
// implementing the Client interface. New panics when client is nil, when more
// than one config is passed, or when a config value is invalid. The caller
// owns the client and is responsible for closing it.
func New(client Client, cfg ...Config) *Store {
	if isNilClient(client) {
		panic("idempotency/redis: nil client")
	}
	if len(cfg) > 1 {
		panic("idempotency/redis: at most one config is accepted")
	}

	c := DefaultConfig()
	if len(cfg) == 1 {
		userCfg := cfg[0]
		if userCfg.NoPrefix {
			c.KeyPrefix = ""
		} else if userCfg.KeyPrefix != "" {
			c.KeyPrefix = userCfg.KeyPrefix
		}
		if userCfg.LockTTL != 0 {
			if userCfg.LockTTL < 0 {
				panic("idempotency/redis: LockTTL must not be negative")
			}
			c.LockTTL = userCfg.LockTTL
		}
		if userCfg.MaxKeyLength != 0 {
			if userCfg.MaxKeyLength < minKeyLength {
				panic(fmt.Sprintf("idempotency/redis: MaxKeyLength must be at least %d", minKeyLength))
			}
			c.MaxKeyLength = userCfg.MaxKeyLength
		}
	}

	return &Store{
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
func (s *Store) makeKey(key string) string {
	return capKey(joinPrefix(s.keyPrefix, key), s.maxKeyLength)
}

// makeLockKey creates the lock key for a given idempotency key. Lock keys live
// in a reserved "lock:" namespace and hash the data key.
func (s *Store) makeLockKey(key string) string {
	return capKey(joinPrefix(s.keyPrefix, lockKeyPrefix+hashKey(key)), s.maxKeyLength)
}

// Get retrieves a cached response by key from Redis.
// Returns the cached record, true if found, and any error.
// If not found, returns false and nil error.
func (s *Store) Get(ctx context.Context, key string) (idempotency.Record, bool, error) {
	data, err := s.client.Get(ctx, s.makeKey(key)).Bytes()
	if errors.Is(err, redis.Nil) {
		return idempotency.Record{}, false, nil
	}
	if err != nil {
		return idempotency.Record{}, false, err
	}

	var record idempotency.Record
	if err := json.Unmarshal(data, &record); err != nil {
		return idempotency.Record{}, false, fmt.Errorf("failed to unmarshal idempotency record: %w", err)
	}

	return record, true, nil
}

// Set stores a response in Redis with the given TTL. A zero TTL stores the
// record without expiry; a negative TTL is rejected.
// Returns an error if the operation fails.
func (s *Store) Set(ctx context.Context, key string, record idempotency.Record, ttl time.Duration) error {
	if ttl < 0 {
		return fmt.Errorf("idempotency/redis: negative TTL %v", ttl)
	}
	data, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("failed to marshal idempotency record: %w", err)
	}

	return s.client.Set(ctx, s.makeKey(key), data, ttl).Err()
}

// Delete removes a stored response by key from Redis.
// Returns an error if the operation fails.
func (s *Store) Delete(ctx context.Context, key string) error {
	return s.client.Del(ctx, s.makeKey(key)).Err()
}

// Lock acquires an exclusive lease for the given key using Redis SET NX (set if
// not exists). It stores a unique token as the lock value and returns that
// token to the caller. The lease expires after the configured lockTTL to
// prevent deadlocks. The lease is fixed and is not renewed, so a handler that
// runs longer than lockTTL can overlap with another holder; choose a lockTTL
// above the longest expected handler duration.
func (s *Store) Lock(ctx context.Context, key string) (storage.LockToken, bool, error) {
	token, err := newLockToken()
	if err != nil {
		return "", false, err
	}

	lockKey := s.makeLockKey(key)
	// Use SET NX to atomically set only if not exists
	_, err = s.client.SetArgs(ctx, lockKey, string(token), redis.SetArgs{
		Mode: "NX",
		TTL:  s.lockTTL,
	}).Result()
	if errors.Is(err, redis.Nil) {
		// Key already exists - lock not acquired
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return token, true, nil
}

// Unlock releases the lease for the given key only if token matches the value
// stored by Lock. It returns storage.ErrLockNotHeld when the token is stale,
// for example after the TTL expired and another request acquired the lock.
// Compare-and-delete keeps a stale holder from releasing a newer lease; it
// does not prevent the overlap that a missing lease renewal allows.
func (s *Store) Unlock(ctx context.Context, key string, token storage.LockToken) error {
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

// Close releases resources associated with the store. The caller owns the
// Redis client, so Close does not close it.
func (s *Store) Close() error {
	return nil
}
