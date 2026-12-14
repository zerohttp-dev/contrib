package redis

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"go.zerohttp.dev/zerohttp/v2/middleware/cache"
)

const (
	defaultKeyPrefix    = "zerohttp:cache:"
	defaultMaxKeyLength = 512
	minKeyLength        = len("sha256:") + sha256.Size*2
	keyHashPrefix       = "sha256:"
)

// Client is the interface for Redis operations used by Store.
// This interface allows for mocking in tests and accepts:
//   - *redis.Client (single-node Redis)
//   - *redis.ClusterClient (Redis Cluster)
//   - redis.UniversalClient (abstract client for any Redis deployment)
type Client interface {
	Get(ctx context.Context, key string) *redis.StringCmd
	Set(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd
	Del(ctx context.Context, keys ...string) *redis.IntCmd
}

// Config configures the Store.
type Config struct {
	// KeyPrefix is the prefix for cache keys. A separator is inserted when the
	// prefix does not already end with a colon. It covers every key the store
	// writes. The default is shared by all applications using the same Redis
	// database, so set an application-specific value when Redis is shared.
	// Default: "zerohttp:cache:".
	KeyPrefix string
	// NoPrefix disables the default namespace. Use it when keys must not be
	// prefixed, for example when the Redis client already selects a database.
	NoPrefix bool
	// MaxKeyLength is the maximum length of a Redis key. Longer keys are
	// replaced by a SHA-256 digest. Defaults to 512. Redis maxmemory-policy,
	// not this store, bounds the total number of keys.
	MaxKeyLength int
}

// DefaultConfig returns the default configuration for Store.
func DefaultConfig() Config {
	return Config{
		KeyPrefix:    defaultKeyPrefix,
		MaxKeyLength: defaultMaxKeyLength,
	}
}

// Store implements cache.Store using Redis as the backend.
// This allows caching to work across multiple server instances.
type Store struct {
	client       Client
	prefix       string
	maxKeyLength int
}

// New creates a new Redis-backed cache store.
// This allows caching to work across multiple server instances.
// The client can be *redis.Client, *redis.ClusterClient, redis.UniversalClient, or any type
// implementing the Client interface. New panics when client is nil, when more
// than one config is passed, or when a config value is invalid. The caller
// owns the client and is responsible for closing it.
func New(client Client, cfg ...Config) *Store {
	if isNilClient(client) {
		panic("cache/redis: nil client")
	}
	if len(cfg) > 1 {
		panic("cache/redis: at most one config is accepted")
	}

	c := DefaultConfig()
	if len(cfg) == 1 {
		userCfg := cfg[0]
		if userCfg.NoPrefix {
			c.KeyPrefix = ""
		} else if userCfg.KeyPrefix != "" {
			c.KeyPrefix = userCfg.KeyPrefix
		}
		if userCfg.MaxKeyLength != 0 {
			if userCfg.MaxKeyLength < minKeyLength {
				panic(fmt.Sprintf("cache/redis: MaxKeyLength must be at least %d", minKeyLength))
			}
			c.MaxKeyLength = userCfg.MaxKeyLength
		}
	}

	return &Store{
		client:       client,
		prefix:       c.KeyPrefix,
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
	return capKey(joinPrefix(s.prefix, key), s.maxKeyLength)
}

// Get retrieves a cached response by key from Redis.
// Returns the cached record, true if found, and any error.
// If not found, returns false and nil error.
func (s *Store) Get(ctx context.Context, key string) (cache.Record, bool, error) {
	data, err := s.client.Get(ctx, s.makeKey(key)).Bytes()
	if errors.Is(err, redis.Nil) {
		return cache.Record{}, false, nil
	}
	if err != nil {
		return cache.Record{}, false, err
	}

	var record cache.Record
	if err := json.Unmarshal(data, &record); err != nil {
		return cache.Record{}, false, fmt.Errorf("failed to unmarshal cache record: %w", err)
	}

	return record, true, nil
}

// Set stores a response in Redis with the given TTL. A zero TTL stores the
// record without expiry; a negative TTL is rejected.
// Returns an error if the operation fails.
func (s *Store) Set(ctx context.Context, key string, record cache.Record, ttl time.Duration) error {
	if ttl < 0 {
		return fmt.Errorf("cache/redis: negative TTL %v", ttl)
	}
	data, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("failed to marshal cache record: %w", err)
	}

	return s.client.Set(ctx, s.makeKey(key), data, ttl).Err()
}

// Delete removes a cached response by key from Redis.
// Returns an error if the operation fails.
func (s *Store) Delete(ctx context.Context, key string) error {
	return s.client.Del(ctx, s.makeKey(key)).Err()
}

// Close releases resources associated with the store. The caller owns the
// Redis client, so Close does not close it.
func (s *Store) Close() error {
	return nil
}
