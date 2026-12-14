package redis

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	zratelimit "go.zerohttp.dev/zerohttp/v2/middleware/ratelimit"
)

const (
	defaultKeyPrefix    = "zerohttp:ratelimit:"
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
	Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd
}

// tokenBucketScript is a Lua script that atomically handles token bucket rate limiting.
// Keys: [bucket_key]
// Args: [capacity, refill_rate_per_second]
// Returns: [allowed (1 or 0), remaining_tokens, reset_time_unix_millis]
//
//nolint:gosec // Lua script text, not a credential
const tokenBucketScript = `
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

local bucket = redis.call('HMGET', key, 'tokens', 'last_refill')
local tokens = tonumber(bucket[1])
local last_refill = tonumber(bucket[2])

if tokens == nil then
    tokens = capacity - 1
    redis.call('HMSET', key, 'tokens', tokens, 'last_refill', now)
    local ttl = math.ceil((capacity - tokens) / refill_rate)
    if ttl < 1 then ttl = 1 end
    redis.call('EXPIRE', key, ttl)
    return {1, tokens, math.floor(now + (capacity - tokens) / refill_rate * 1000)}
end

local elapsed = (now - last_refill) / 1000.0
local refill = elapsed * refill_rate
tokens = math.min(capacity, tokens + refill)

if tokens >= 1 then
    tokens = tokens - 1
    redis.call('HMSET', key, 'tokens', tokens, 'last_refill', now)
    -- Keep the key alive until the bucket is full again. Otherwise an idle
    -- window can expire the key while it is still short of capacity and grant
    -- a free bucket.
    local ttl = math.ceil((capacity - tokens) / refill_rate)
    if ttl < 1 then ttl = 1 end
    redis.call('EXPIRE', key, ttl)
    local reset_time = now + math.ceil((capacity - tokens) / refill_rate * 1000)
    return {1, math.floor(tokens), reset_time}
else
    -- Persist the refilled tokens too. Otherwise every denied request
    -- discards the accumulated refill and the bucket never recovers.
    redis.call('HMSET', key, 'tokens', tokens, 'last_refill', now)
    local ttl = math.ceil((capacity - tokens) / refill_rate)
    if ttl < 1 then ttl = 1 end
    redis.call('EXPIRE', key, ttl)
    local reset_time = now + math.ceil((capacity - tokens) / refill_rate * 1000)
    return {0, 0, reset_time}
end
`

// fixedWindowScript atomically increments the counter and applies the window
// TTL. Keys: [counter_key]. Args: [window_ms].
// Returns: [count, ttl_ms, reset_time_unix_millis].
const fixedWindowScript = `
local key = KEYS[1]
local window_ms = tonumber(ARGV[1])
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

local count = redis.call('INCR', key)
local ttl = redis.call('PTTL', key)
if count == 1 or ttl < 0 then
    redis.call('PEXPIRE', key, window_ms)
    ttl = window_ms
end
return {count, ttl, now + ttl}
`

// slidingWindowScript atomically trims, counts, and records a request.
// Keys: [sorted_set_key]. Args: [rate, window_ms, member].
// Returns: [allowed (1 or 0), remaining, reset_time_ms].
const slidingWindowScript = `
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local member = ARGV[3]
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local window_start = now - window_ms

redis.call('ZREMRANGEBYSCORE', key, '-inf', window_start)
local count = redis.call('ZCARD', key)

if count >= rate then
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    local reset = now + window_ms
    if oldest[2] then reset = tonumber(oldest[2]) + window_ms end
    return {0, 0, reset}
end

redis.call('ZADD', key, now, member)
redis.call('PEXPIRE', key, window_ms)

local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
local reset = now + window_ms
if oldest[2] then reset = tonumber(oldest[2]) + window_ms end
return {1, rate - count - 1, reset}
`

// Config configures the Store.
type Config struct {
	// KeyPrefix is the prefix for Redis keys. A separator is inserted when the
	// prefix does not already end with a colon. It covers every key the store
	// writes. The default is shared by all applications using the same Redis
	// database, so applications using it share buckets with the same client
	// key, rate, window, and algorithm. Set an application-specific value when
	// Redis is shared. Default: "zerohttp:ratelimit:".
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

// Store implements ratelimit.Store using Redis for distributed
// rate limiting across multiple server instances. Limits are taken from each
// request, so one store can serve middleware instances with different rates,
// windows, and algorithms. Algorithms use the Redis server clock, so client
// clock skew does not affect refill or reset times.
type Store struct {
	client       Client
	keyPrefix    string
	memberPrefix string
	seq          atomic.Uint64
	maxKeyLength int
}

var _ zratelimit.Store = (*Store)(nil)

// New creates a new Redis-backed rate limit store.
// This allows rate limiting to work across multiple server instances.
// The client can be *redis.Client, *redis.ClusterClient, redis.UniversalClient, or any type
// implementing the Client interface. New panics when client is nil, when more
// than one config is passed, or when a config value is invalid. The caller
// owns the client and is responsible for closing it.
func New(client Client, cfg ...Config) *Store {
	if isNilClient(client) {
		panic("ratelimit/redis: nil client")
	}
	if len(cfg) > 1 {
		panic("ratelimit/redis: at most one config is accepted")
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
				panic(fmt.Sprintf("ratelimit/redis: MaxKeyLength must be at least %d", minKeyLength))
			}
			c.MaxKeyLength = userCfg.MaxKeyLength
		}
	}

	// A per-store prefix keeps sorted-set members unique across processes.
	var prefixBytes [8]byte
	_, _ = rand.Read(prefixBytes[:])

	return &Store{
		client:       client,
		keyPrefix:    c.KeyPrefix,
		memberPrefix: hex.EncodeToString(prefixBytes[:]),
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

// key returns the Redis key for an algorithm, policy, and rate-limit key.
func (s *Store) key(kind string, limit zratelimit.Limit, key string) string {
	// Include the rate and window so middleware instances that share a store
	// cannot share, refill, or reset each other's buckets.
	policy := fmt.Sprintf("%s:%d:%d", kind, limit.Rate, limit.Window.Milliseconds())
	return capKey(joinPrefix(s.keyPrefix, policy+":"+key), s.maxKeyLength)
}

// CheckAndRecord implements the Store interface using Redis.
// Dispatches to the algorithm in the request's Limit. A Redis failure or an
// unexpected script result is returned as an error; the ratelimit middleware
// applies its own FailOpen policy.
func (s *Store) CheckAndRecord(ctx context.Context, req zratelimit.CheckRequest) (zratelimit.CheckResult, error) {
	if req.Limit.Rate <= 0 {
		return zratelimit.CheckResult{}, fmt.Errorf("ratelimit/redis: invalid rate %d", req.Limit.Rate)
	}
	if req.Limit.Window <= 0 {
		return zratelimit.CheckResult{}, fmt.Errorf("ratelimit/redis: invalid window %v", req.Limit.Window)
	}

	switch req.Limit.Algorithm {
	case "", zratelimit.TokenBucket:
		return s.checkTokenBucket(ctx, req)
	case zratelimit.FixedWindow:
		return s.checkFixedWindow(ctx, req)
	case zratelimit.SlidingWindow:
		return s.checkSlidingWindow(ctx, req)
	default:
		return zratelimit.CheckResult{}, fmt.Errorf(
			"ratelimit/redis: unsupported algorithm %q", req.Limit.Algorithm,
		)
	}
}

// scriptValues converts a Lua script result to its integer fields. Scripts
// must return the documented number of integer values.
func scriptValues(result any, want int) ([]int64, error) {
	values, ok := result.([]any)
	if !ok {
		return nil, fmt.Errorf("ratelimit/redis: script returned %T, want %d values", result, want)
	}
	if len(values) != want {
		return nil, fmt.Errorf("ratelimit/redis: script returned %d values, want %d", len(values), want)
	}
	out := make([]int64, len(values))
	for i, value := range values {
		n, ok := value.(int64)
		if !ok {
			return nil, fmt.Errorf("ratelimit/redis: script value %d is %T, want int64", i, value)
		}
		out[i] = n
	}
	return out, nil
}

// checkTokenBucket implements the token bucket algorithm using a Lua script
// for atomic operations. Supports burst by accumulating unused tokens.
func (s *Store) checkTokenBucket(ctx context.Context, req zratelimit.CheckRequest) (zratelimit.CheckResult, error) {
	redisKey := s.key("tb", req.Limit, req.Key)
	capacity := float64(req.Limit.Rate)
	refillRate := capacity / req.Limit.Window.Seconds() // tokens per second

	result, err := s.client.Eval(ctx, tokenBucketScript, []string{redisKey}, capacity, refillRate).Result()
	if err != nil {
		return zratelimit.CheckResult{}, fmt.Errorf("ratelimit/redis: token bucket check: %w", err)
	}
	values, err := scriptValues(result, 3)
	if err != nil {
		return zratelimit.CheckResult{}, err
	}

	return zratelimit.CheckResult{
		Allowed:   values[0] == 1,
		Remaining: int(values[1]),
		Reset:     time.UnixMilli(values[2]),
	}, nil
}

// checkFixedWindow implements the fixed window counter algorithm.
// Uses INCR with EXPIRE for atomic counter operations.
func (s *Store) checkFixedWindow(ctx context.Context, req zratelimit.CheckRequest) (zratelimit.CheckResult, error) {
	redisKey := s.key("fw", req.Limit, req.Key)
	windowMs := req.Limit.Window.Milliseconds()

	result, err := s.client.Eval(ctx, fixedWindowScript, []string{redisKey}, windowMs).Result()
	if err != nil {
		return zratelimit.CheckResult{}, fmt.Errorf("ratelimit/redis: fixed window check: %w", err)
	}
	values, err := scriptValues(result, 3)
	if err != nil {
		return zratelimit.CheckResult{}, err
	}

	count := values[0]
	resetTime := time.UnixMilli(values[2])

	if count > int64(req.Limit.Rate) {
		return zratelimit.CheckResult{Allowed: false, Remaining: 0, Reset: resetTime}, nil
	}

	return zratelimit.CheckResult{
		Allowed:   true,
		Remaining: req.Limit.Rate - int(count),
		Reset:     resetTime,
	}, nil
}

// checkSlidingWindow implements the sliding window algorithm using Redis sorted sets.
// Tracks individual request timestamps for precise rate limiting.
func (s *Store) checkSlidingWindow(ctx context.Context, req zratelimit.CheckRequest) (zratelimit.CheckResult, error) {
	redisKey := s.key("sw", req.Limit, req.Key)
	member := fmt.Sprintf("%s:%d", s.memberPrefix, s.seq.Add(1))

	result, err := s.client.Eval(ctx, slidingWindowScript, []string{redisKey},
		req.Limit.Rate,
		req.Limit.Window.Milliseconds(),
		member,
	).Result()
	if err != nil {
		return zratelimit.CheckResult{}, fmt.Errorf("ratelimit/redis: sliding window check: %w", err)
	}
	values, err := scriptValues(result, 3)
	if err != nil {
		return zratelimit.CheckResult{}, err
	}

	return zratelimit.CheckResult{
		Allowed:   values[0] == 1,
		Remaining: int(values[1]),
		Reset:     time.UnixMilli(values[2]),
	}, nil
}

// Close releases resources associated with the store. The caller owns the
// Redis client, so Close does not close it.
func (s *Store) Close() error {
	return nil
}
