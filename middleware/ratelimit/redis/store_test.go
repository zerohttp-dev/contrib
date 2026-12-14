package redis

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.zerohttp.dev/zerohttp/v2/middleware/ratelimit"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

// mockRedisClient implements the Client interface for testing.
type mockRedisClient struct {
	eval func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd
}

func (m *mockRedisClient) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	if m.eval != nil {
		return m.eval(ctx, script, keys, args...)
	}
	// Default: return allowed (1), remaining, reset_time for token bucket.
	cmd := redis.NewCmd(ctx, "eval", script, len(keys))
	cmd.SetVal([]any{int64(1), int64(9), time.Now().Add(time.Minute).UnixMilli()})
	return cmd
}

func testLimit(algorithm ratelimit.Algorithm) ratelimit.Limit {
	return ratelimit.Limit{Rate: 10, Window: time.Minute, Algorithm: algorithm}
}

func check(t *testing.T, store *Store, key string, now time.Time, limit ratelimit.Limit) (ratelimit.CheckResult, error) {
	t.Helper()
	return store.CheckAndRecord(context.Background(), ratelimit.CheckRequest{
		Key:   key,
		Now:   now,
		Limit: limit,
	})
}

func TestNewStore(t *testing.T) {
	client := &mockRedisClient{}

	store := New(client, Config{KeyPrefix: "custom:"})

	zhtest.AssertNotNil(t, store)
	zhtest.AssertEqual(t, client, store.client)
	zhtest.AssertEqual(t, "custom:", store.keyPrefix)
	zhtest.AssertNotEmpty(t, store.memberPrefix)
}

func TestNewStore_Defaults(t *testing.T) {
	client := &mockRedisClient{}

	store := New(client)

	zhtest.AssertNotNil(t, store)
	zhtest.AssertEqual(t, client, store.client)
	zhtest.AssertEqual(t, defaultKeyPrefix, store.keyPrefix)
}

func TestStore_CheckAndRecord_Allowed(t *testing.T) {
	now := time.Now()
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetVal([]any{int64(1), int64(9), now.Add(time.Minute).UnixMilli()})
			return cmd
		},
	}
	store := New(client)

	result, err := check(t, store, "test-key", now, testLimit(ratelimit.SlidingWindow))

	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, result.Allowed)
	zhtest.AssertEqual(t, 9, result.Remaining)
	zhtest.AssertEqual(t, now.Add(time.Minute).UnixMilli(), result.Reset.UnixMilli())
}

func TestStore_CheckAndRecord_Denied(t *testing.T) {
	now := time.Now()
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetVal([]any{int64(0), int64(0), now.Add(30 * time.Second).UnixMilli()})
			return cmd
		},
	}
	store := New(client)

	result, err := check(t, store, "test-key", now, testLimit(ratelimit.SlidingWindow))

	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, result.Allowed)
	zhtest.AssertEqual(t, 0, result.Remaining)
	zhtest.AssertTrue(t, result.Reset.After(now))
}

func TestStore_CheckAndRecord_RedisError(t *testing.T) {
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetErr(errors.New("redis connection error"))
			return cmd
		},
	}
	store := New(client)

	for _, algorithm := range []ratelimit.Algorithm{
		ratelimit.TokenBucket,
		ratelimit.FixedWindow,
		ratelimit.SlidingWindow,
	} {
		t.Run(string(algorithm), func(t *testing.T) {
			result, err := check(t, store, "test-key", time.Now(), testLimit(algorithm))
			zhtest.AssertErrorContains(t, err, "redis connection error")
			zhtest.AssertEqual(t, ratelimit.CheckResult{}, result)
		})
	}
}

func TestStore_CheckAndRecord_InvalidResult(t *testing.T) {
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetVal("invalid")
			return cmd
		},
	}
	store := New(client)

	for _, algorithm := range []ratelimit.Algorithm{
		ratelimit.TokenBucket,
		ratelimit.FixedWindow,
		ratelimit.SlidingWindow,
	} {
		t.Run(string(algorithm), func(t *testing.T) {
			result, err := check(t, store, "test-key", time.Now(), testLimit(algorithm))
			zhtest.AssertErrorContains(t, err, "script returned")
			zhtest.AssertEqual(t, ratelimit.CheckResult{}, result)
		})
	}
}

func TestStore_CheckAndRecord_InvalidLimit(t *testing.T) {
	store := New(&mockRedisClient{})
	now := time.Now()

	t.Run("zero rate", func(t *testing.T) {
		_, err := check(t, store, "key", now, ratelimit.Limit{Window: time.Minute})
		zhtest.AssertErrorContains(t, err, "invalid rate")
	})

	t.Run("zero window", func(t *testing.T) {
		_, err := check(t, store, "key", now, ratelimit.Limit{Rate: 10})
		zhtest.AssertErrorContains(t, err, "invalid window")
	})

	t.Run("unknown algorithm", func(t *testing.T) {
		_, err := check(t, store, "key", now, ratelimit.Limit{
			Rate: 10, Window: time.Minute, Algorithm: "unknown",
		})
		zhtest.AssertErrorContains(t, err, "unsupported algorithm")
	})
}

func TestStore_DefaultAlgorithm(t *testing.T) {
	var script string
	client := &mockRedisClient{
		eval: func(ctx context.Context, s string, keys []string, args ...any) *redis.Cmd {
			script = s
			cmd := redis.NewCmd(ctx, "eval", s, len(keys))
			cmd.SetVal([]any{int64(1), int64(5), time.Now().Add(time.Second).UnixMilli()})
			return cmd
		},
	}
	store := New(client)

	result, err := check(t, store, "test-key", time.Now(), testLimit(""))

	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, result.Allowed)
	zhtest.AssertEqual(t, 5, result.Remaining)
	zhtest.AssertEqual(t, tokenBucketScript, script)
}

func TestStore_SlidingWindow_UsesAtomicScript(t *testing.T) {
	var script string
	client := &mockRedisClient{
		eval: func(ctx context.Context, s string, keys []string, args ...any) *redis.Cmd {
			script = s
			cmd := redis.NewCmd(ctx, "eval", s, len(keys))
			cmd.SetVal([]any{int64(1), int64(9), time.Now().Add(time.Minute).UnixMilli()})
			return cmd
		},
	}
	store := New(client)

	_, err := check(t, store, "test-key", time.Now(), testLimit(ratelimit.SlidingWindow))
	zhtest.AssertNoError(t, err)
	zhtest.AssertEqual(t, slidingWindowScript, script)
}

func TestStore_SlidingWindow_ScriptArgs(t *testing.T) {
	var args []any
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, a ...any) *redis.Cmd {
			args = a
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetVal([]any{int64(1), int64(9), time.Now().Add(time.Minute).UnixMilli()})
			return cmd
		},
	}
	window := time.Minute
	store := New(client)
	now := time.Now()

	_, err := check(t, store, "test-key", now, ratelimit.Limit{
		Rate: 10, Window: window, Algorithm: ratelimit.SlidingWindow,
	})
	zhtest.AssertNoError(t, err)

	zhtest.AssertEqual(t, 3, len(args))
	zhtest.AssertEqual(t, 10, args[0])
	zhtest.AssertEqual(t, window.Milliseconds(), args[1])
	zhtest.AssertNotEmpty(t, args[2])
}

func TestStore_TokenBucket_Allowed(t *testing.T) {
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetVal([]any{int64(1), int64(5), time.Now().Add(time.Second).UnixMilli()})
			return cmd
		},
	}
	store := New(client)
	now := time.Now()

	result, err := check(t, store, "test-key", now, testLimit(ratelimit.TokenBucket))

	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, result.Allowed)
	zhtest.AssertEqual(t, 5, result.Remaining)
	zhtest.AssertTrue(t, result.Reset.After(now))
}

func TestStore_TokenBucket_Denied(t *testing.T) {
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetVal([]any{int64(0), int64(0), time.Now().Add(time.Second).UnixMilli()})
			return cmd
		},
	}
	store := New(client)
	now := time.Now()

	result, err := check(t, store, "test-key", now, testLimit(ratelimit.TokenBucket))

	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, result.Allowed)
	zhtest.AssertEqual(t, 0, result.Remaining)
	zhtest.AssertTrue(t, result.Reset.After(now))
}

func TestStore_TokenBucket_ScriptArgs(t *testing.T) {
	var args []any
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, a ...any) *redis.Cmd {
			args = a
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetVal([]any{int64(1), int64(9), time.Now().Add(time.Second).UnixMilli()})
			return cmd
		},
	}
	window := time.Minute
	store := New(client)
	now := time.Now()

	_, err := check(t, store, "test-key", now, ratelimit.Limit{
		Rate: 10, Window: window, Algorithm: ratelimit.TokenBucket,
	})
	zhtest.AssertNoError(t, err)

	zhtest.AssertEqual(t, 2, len(args))
	zhtest.AssertEqual(t, float64(10), args[0])
	zhtest.AssertEqual(t, float64(10)/window.Seconds(), args[1])
}

func TestStore_KeyPrefix(t *testing.T) {
	var capturedKey string
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
			capturedKey = keys[0]
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetVal([]any{int64(1), int64(9), time.Now().Add(time.Minute).UnixMilli()})
			return cmd
		},
	}
	store := New(client)

	limit := testLimit(ratelimit.SlidingWindow)
	_, err := check(t, store, "user-123", time.Now(), limit)

	zhtest.AssertNoError(t, err)
	zhtest.AssertEqual(t, fmt.Sprintf("%ssw:%d:%d:user-123", defaultKeyPrefix, limit.Rate, limit.Window.Milliseconds()), capturedKey)
}

func TestStore_TokenBucket_KeyPrefix(t *testing.T) {
	var capturedKey string
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
			capturedKey = keys[0]
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetVal([]any{int64(1), int64(9), time.Now().Add(time.Second).UnixMilli()})
			return cmd
		},
	}
	store := New(client)

	limit := testLimit(ratelimit.TokenBucket)
	_, err := check(t, store, "user-123", time.Now(), limit)

	zhtest.AssertNoError(t, err)
	zhtest.AssertEqual(t, fmt.Sprintf("%stb:%d:%d:user-123", defaultKeyPrefix, limit.Rate, limit.Window.Milliseconds()), capturedKey)
}

func TestStore_FixedWindow_Allowed(t *testing.T) {
	now := time.Now()
	reset := now.Add(time.Minute).UnixMilli()
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetVal([]any{int64(5), int64(60000), reset})
			return cmd
		},
	}
	store := New(client)

	result, err := check(t, store, "test-key", now, testLimit(ratelimit.FixedWindow))

	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, result.Allowed)
	zhtest.AssertEqual(t, 5, result.Remaining)
	zhtest.AssertEqual(t, reset, result.Reset.UnixMilli())
}

func TestStore_FixedWindow_Denied(t *testing.T) {
	now := time.Now()
	reset := now.Add(time.Minute).UnixMilli()
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetVal([]any{int64(11), int64(60000), reset})
			return cmd
		},
	}
	store := New(client)

	result, err := check(t, store, "test-key", now, testLimit(ratelimit.FixedWindow))

	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, result.Allowed)
	zhtest.AssertEqual(t, 0, result.Remaining)
	zhtest.AssertEqual(t, reset, result.Reset.UnixMilli())
}

func TestStore_FixedWindow_ScriptArgs(t *testing.T) {
	var args []any
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, a ...any) *redis.Cmd {
			args = a
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetVal([]any{int64(1), int64(60000), time.Now().Add(time.Minute).UnixMilli()})
			return cmd
		},
	}
	store := New(client)

	_, err := check(t, store, "test-key", time.Now(), testLimit(ratelimit.FixedWindow))
	zhtest.AssertNoError(t, err)

	zhtest.AssertEqual(t, 1, len(args))
	zhtest.AssertEqual(t, int64(60000), args[0])
}

func TestStore_FixedWindow_KeyPrefix(t *testing.T) {
	var capturedKey string
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
			capturedKey = keys[0]
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetVal([]any{int64(1), int64(60000), time.Now().Add(time.Minute).UnixMilli()})
			return cmd
		},
	}
	store := New(client)

	limit := testLimit(ratelimit.FixedWindow)
	_, err := check(t, store, "user-123", time.Now(), limit)

	zhtest.AssertNoError(t, err)
	zhtest.AssertEqual(t, fmt.Sprintf("%sfw:%d:%d:user-123", defaultKeyPrefix, limit.Rate, limit.Window.Milliseconds()), capturedKey)
}

func TestStore_ImplementsInterface(t *testing.T) {
	store := New(&mockRedisClient{})

	// Compile-time check that Store implements ratelimit.Store.
	var _ ratelimit.Store = store
}

func TestStore_Close(t *testing.T) {
	store := New(&mockRedisClient{})

	zhtest.AssertNoError(t, store.Close())
}

func TestStore_DefaultConfig(t *testing.T) {
	cfg := DefaultConfig()
	zhtest.AssertEqual(t, defaultKeyPrefix, cfg.KeyPrefix)
	zhtest.AssertEqual(t, defaultMaxKeyLength, cfg.MaxKeyLength)
}

func TestStore_NewValidation(t *testing.T) {
	zhtest.AssertPanicContains(t, func() { New(nil) }, "nil client")
	zhtest.AssertPanicContains(t, func() {
		New(&mockRedisClient{}, Config{}, Config{})
	}, "at most one config")
	zhtest.AssertPanicContains(t, func() {
		New(&mockRedisClient{}, Config{MaxKeyLength: 10})
	}, "MaxKeyLength")
}

func TestStore_NoPrefix(t *testing.T) {
	var capturedKey string
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
			capturedKey = keys[0]
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetVal([]any{int64(1), int64(9), time.Now().Add(time.Minute).UnixMilli()})
			return cmd
		},
	}
	store := New(client, Config{NoPrefix: true})

	limit := testLimit(ratelimit.SlidingWindow)
	_, err := check(t, store, "user-123", time.Now(), limit)
	zhtest.AssertNoError(t, err)
	zhtest.AssertEqual(t, fmt.Sprintf("sw:%d:%d:user-123", limit.Rate, limit.Window.Milliseconds()), capturedKey)
}

func TestStore_KeyLengthCap(t *testing.T) {
	store := New(&mockRedisClient{}, Config{MaxKeyLength: minKeyLength})

	longKey := strings.Repeat("a", 100)
	limit := testLimit(ratelimit.SlidingWindow)
	key := store.key("sw", limit, longKey)
	zhtest.AssertTrue(t, len(key) <= minKeyLength)
	zhtest.AssertEqual(t, key, store.key("sw", limit, longKey))
	zhtest.AssertNotEqual(t, key, store.key("sw", limit, longKey+"b"))
}

func TestStore_PoliciesUseSeparateKeys(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = client.Close() }()

	store := New(client)
	ctx := context.Background()
	start := time.Now().UTC()
	mr.SetTime(start)

	strict := ratelimit.Limit{Rate: 5, Window: time.Hour, Algorithm: ratelimit.TokenBucket}
	lax := ratelimit.Limit{Rate: 100, Window: time.Minute, Algorithm: ratelimit.TokenBucket}
	check := func(limit ratelimit.Limit) bool {
		t.Helper()
		result, err := store.CheckAndRecord(ctx, ratelimit.CheckRequest{Key: "ip", Now: start, Limit: limit})
		zhtest.AssertNoError(t, err)
		return result.Allowed
	}

	for i := 0; i < strict.Rate; i++ {
		zhtest.AssertTrue(t, check(strict))
	}
	zhtest.AssertFalse(t, check(strict))

	// A lax limiter on the same key must not refill the strict bucket.
	mr.FastForward(6 * time.Second)
	zhtest.AssertTrue(t, check(lax))
	zhtest.AssertFalse(t, check(strict))
}

func TestStore_TokenBucket_ResetAndTTLWithRealScript(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = client.Close() }()

	store := New(client)
	ctx := context.Background()
	start := time.Now().UTC()
	mr.SetTime(start)
	limit := ratelimit.Limit{Rate: 5, Window: time.Minute, Algorithm: ratelimit.TokenBucket}
	key := fmt.Sprintf("%stb:%d:%d:user", defaultKeyPrefix, limit.Rate, limit.Window.Milliseconds())

	checkAt := func(now time.Time) ratelimit.CheckResult {
		t.Helper()
		result, err := store.CheckAndRecord(ctx, ratelimit.CheckRequest{Key: "user", Now: now, Limit: limit})
		zhtest.AssertNoError(t, err)
		zhtest.AssertTrue(t, result.Reset.After(now))
		return result
	}

	// The first request consumes one token. The reset is the time until the
	// bucket is full again, which is one token's interval for this burst.
	result := checkAt(start)
	zhtest.AssertTrue(t, result.Allowed)
	zhtest.AssertEqual(t, 4, result.Remaining)

	// Keep the bucket alive through the original fixed TTL while checking
	// that every result reports a reset in the future.
	for i := 1; i <= 5; i++ {
		now := start.Add(time.Duration(i) * 10 * time.Second)
		mr.SetTime(now)
		mr.FastForward(10 * time.Second)
		result = checkAt(now)
		zhtest.AssertTrue(t, result.Allowed)
	}

	// Spend the bucket late in the original key lifetime. A fixed TTL set
	// only at creation would leave the key about one second from expiry.
	late := start.Add(59 * time.Second)
	mr.SetTime(late)
	mr.FastForward(9 * time.Second)
	for range 3 {
		result = checkAt(late)
		zhtest.AssertTrue(t, result.Allowed)
	}
	result = checkAt(late)
	zhtest.AssertFalse(t, result.Allowed)

	// The key must stay alive long enough to cover a full refill from the
	// last write. Without refreshing the TTL it would expire almost
	// immediately and grant a free bucket.
	zhtest.AssertTrue(t, mr.TTL(key) > time.Second)
}

func BenchmarkStore_CheckAndRecord(b *testing.B) {
	client := &mockRedisClient{
		eval: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
			cmd := redis.NewCmd(ctx, "eval", script, len(keys))
			cmd.SetVal([]any{int64(1), int64(9), time.Now().Add(time.Minute).UnixMilli()})
			return cmd
		},
	}
	store := New(client)
	ctx := context.Background()
	now := time.Now()
	limit := ratelimit.Limit{Rate: 1000, Window: time.Minute, Algorithm: ratelimit.SlidingWindow}

	b.ResetTimer()
	for b.Loop() {
		_, _ = store.CheckAndRecord(ctx, ratelimit.CheckRequest{
			Key:   fmt.Sprintf("key-%d", b.N%100),
			Now:   now,
			Limit: limit,
		})
	}
}
