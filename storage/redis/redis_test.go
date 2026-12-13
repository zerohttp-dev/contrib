package storage

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.zerohttp.dev/zerohttp/v2/storage"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

// mockRedisClient is a test double for storage.Client.
type mockRedisClient struct {
	getFunc     func(ctx context.Context, key string) *redis.StringCmd
	setFunc     func(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd
	setArgsFunc func(ctx context.Context, key string, value any, args redis.SetArgs) *redis.StatusCmd
	delFunc     func(ctx context.Context, keys ...string) *redis.IntCmd
	evalFunc    func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd
	ttlFunc     func(ctx context.Context, key string) *redis.DurationCmd
	closeFunc   func() error
}

func (m *mockRedisClient) Get(ctx context.Context, key string) *redis.StringCmd {
	if m.getFunc != nil {
		return m.getFunc(ctx, key)
	}
	return redis.NewStringCmd(context.Background(), "GET", key)
}

func (m *mockRedisClient) Set(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd {
	if m.setFunc != nil {
		return m.setFunc(ctx, key, value, expiration)
	}
	return redis.NewStatusCmd(context.Background(), "SET", key, value)
}

func (m *mockRedisClient) SetArgs(ctx context.Context, key string, value any, args redis.SetArgs) *redis.StatusCmd {
	if m.setArgsFunc != nil {
		return m.setArgsFunc(ctx, key, value, args)
	}
	return redis.NewStatusCmd(context.Background(), "SET", key, value)
}

func (m *mockRedisClient) Del(ctx context.Context, keys ...string) *redis.IntCmd {
	if m.delFunc != nil {
		return m.delFunc(ctx, keys...)
	}
	return redis.NewIntCmd(context.Background(), "DEL", keys)
}

func (m *mockRedisClient) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	if m.evalFunc != nil {
		return m.evalFunc(ctx, script, keys, args...)
	}
	return redis.NewCmd(context.Background(), "EVAL", script, keys, args)
}

func (m *mockRedisClient) TTL(ctx context.Context, key string) *redis.DurationCmd {
	if m.ttlFunc != nil {
		return m.ttlFunc(ctx, key)
	}
	return redis.NewDurationCmd(context.Background(), time.Second, "TTL", key)
}

func (m *mockRedisClient) Close() error {
	if m.closeFunc != nil {
		return m.closeFunc()
	}
	return nil
}

func TestNewStorage(t *testing.T) {
	client := &mockRedisClient{}

	t.Run("with defaults", func(t *testing.T) {
		s := New(client)
		zhtest.AssertNotNil(t, s)
		zhtest.AssertEqual(t, "", s.keyPrefix)
		zhtest.AssertEqual(t, 30*time.Second, s.lockTTL)
	})

	t.Run("with prefix", func(t *testing.T) {
		s := New(client, Config{KeyPrefix: "test"})
		zhtest.AssertNotNil(t, s)
		zhtest.AssertEqual(t, "test", s.keyPrefix)
	})

	t.Run("with custom lock TTL", func(t *testing.T) {
		s := New(client, Config{LockTTL: 5 * time.Minute})
		zhtest.AssertNotNil(t, s)
		zhtest.AssertEqual(t, 5*time.Minute, s.lockTTL)
	})

	t.Run("with all options", func(t *testing.T) {
		s := New(client, Config{
			KeyPrefix: "myapp:",
			LockTTL:   1 * time.Minute,
		})
		zhtest.AssertNotNil(t, s)
		zhtest.AssertEqual(t, "myapp:", s.keyPrefix)
		zhtest.AssertEqual(t, 1*time.Minute, s.lockTTL)
	})
}

func TestStorage_Get(t *testing.T) {
	ctx := context.Background()

	t.Run("key found", func(t *testing.T) {
		client := &mockRedisClient{
			getFunc: func(ctx context.Context, key string) *redis.StringCmd {
				cmd := redis.NewStringCmd(ctx, "GET", key)
				cmd.SetVal("hello world")
				return cmd
			},
		}
		s := New(client)

		val, found, err := s.Get(ctx, "mykey")
		zhtest.AssertNoError(t, err)
		zhtest.AssertTrue(t, found)
		zhtest.AssertEqual(t, "hello world", string(val))
	})

	t.Run("key not found", func(t *testing.T) {
		client := &mockRedisClient{
			getFunc: func(ctx context.Context, key string) *redis.StringCmd {
				cmd := redis.NewStringCmd(ctx, "GET", key)
				cmd.SetErr(redis.Nil)
				return cmd
			},
		}
		s := New(client)

		val, found, err := s.Get(ctx, "missing")
		zhtest.AssertNoError(t, err)
		zhtest.AssertFalse(t, found)
		zhtest.AssertNil(t, val)
	})

	t.Run("redis error", func(t *testing.T) {
		client := &mockRedisClient{
			getFunc: func(ctx context.Context, key string) *redis.StringCmd {
				cmd := redis.NewStringCmd(ctx, "GET", key)
				cmd.SetErr(errors.New("connection refused"))
				return cmd
			},
		}
		s := New(client)

		val, found, err := s.Get(ctx, "mykey")
		zhtest.AssertError(t, err)
		zhtest.AssertFalse(t, found)
		zhtest.AssertNil(t, val)
	})

	t.Run("with prefix", func(t *testing.T) {
		var capturedKey string
		client := &mockRedisClient{
			getFunc: func(ctx context.Context, key string) *redis.StringCmd {
				capturedKey = key
				cmd := redis.NewStringCmd(ctx, "GET", key)
				cmd.SetErr(redis.Nil)
				return cmd
			},
		}
		s := New(client, Config{KeyPrefix: "myapp:"})

		_, _, _ = s.Get(ctx, "mykey")
		zhtest.AssertEqual(t, "myapp:mykey", capturedKey)
	})
}

func TestStorage_Set(t *testing.T) {
	ctx := context.Background()

	t.Run("successful set", func(t *testing.T) {
		client := &mockRedisClient{
			setFunc: func(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd {
				cmd := redis.NewStatusCmd(ctx, "SET", key, value)
				cmd.SetVal("OK")
				return cmd
			},
		}
		s := New(client)

		err := s.Set(ctx, "mykey", []byte("hello"), 5*time.Minute)
		zhtest.AssertNoError(t, err)
	})

	t.Run("redis error", func(t *testing.T) {
		client := &mockRedisClient{
			setFunc: func(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd {
				cmd := redis.NewStatusCmd(ctx, "SET", key, value)
				cmd.SetErr(errors.New("connection refused"))
				return cmd
			},
		}
		s := New(client)

		err := s.Set(ctx, "mykey", []byte("hello"), 5*time.Minute)
		zhtest.AssertError(t, err)
	})

	t.Run("with prefix", func(t *testing.T) {
		var capturedKey string
		client := &mockRedisClient{
			setFunc: func(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd {
				capturedKey = key
				cmd := redis.NewStatusCmd(ctx, "SET", key, value)
				return cmd
			},
		}
		s := New(client, Config{KeyPrefix: "myapp:"})

		_ = s.Set(ctx, "mykey", []byte("hello"), 5*time.Minute)
		zhtest.AssertEqual(t, "myapp:mykey", capturedKey)
	})
}

func TestStorage_Claim(t *testing.T) {
	ctx := context.Background()

	t.Run("first claim wins", func(t *testing.T) {
		client := &mockRedisClient{
			setArgsFunc: func(ctx context.Context, key string, value any, args redis.SetArgs) *redis.StatusCmd {
				cmd := redis.NewStatusCmd(ctx, "SET", key, value)
				if args.Mode != "NX" {
					cmd.SetErr(errors.New("expected NX mode"))
					return cmd
				}
				cmd.SetVal("OK")
				return cmd
			},
		}
		s := New(client)

		claimed, err := s.Claim(ctx, "mykey", []byte("1"), time.Minute)
		zhtest.AssertNoError(t, err)
		zhtest.AssertTrue(t, claimed)
	})

	t.Run("existing key is not claimed", func(t *testing.T) {
		client := &mockRedisClient{
			setArgsFunc: func(ctx context.Context, key string, value any, _ redis.SetArgs) *redis.StatusCmd {
				cmd := redis.NewStatusCmd(ctx, "SET", key, value)
				cmd.SetErr(redis.Nil)
				return cmd
			},
		}
		s := New(client)

		claimed, err := s.Claim(ctx, "mykey", []byte("1"), time.Minute)
		zhtest.AssertNoError(t, err)
		zhtest.AssertFalse(t, claimed)
	})

	t.Run("redis error", func(t *testing.T) {
		client := &mockRedisClient{
			setArgsFunc: func(ctx context.Context, key string, value any, _ redis.SetArgs) *redis.StatusCmd {
				cmd := redis.NewStatusCmd(ctx, "SET", key, value)
				cmd.SetErr(errors.New("connection refused"))
				return cmd
			},
		}
		s := New(client)

		_, err := s.Claim(ctx, "mykey", []byte("1"), time.Minute)
		zhtest.AssertError(t, err)
	})

	t.Run("negative TTL", func(t *testing.T) {
		s := New(&mockRedisClient{})

		_, err := s.Claim(ctx, "mykey", []byte("1"), -time.Second)
		zhtest.AssertErrorContains(t, err, "negative TTL")
	})

	t.Run("with prefix", func(t *testing.T) {
		var capturedKey string
		client := &mockRedisClient{
			setArgsFunc: func(ctx context.Context, key string, value any, _ redis.SetArgs) *redis.StatusCmd {
				capturedKey = key
				cmd := redis.NewStatusCmd(ctx, "SET", key, value)
				cmd.SetVal("OK")
				return cmd
			},
		}
		s := New(client, Config{KeyPrefix: "myapp:"})

		_, _ = s.Claim(ctx, "mykey", []byte("1"), time.Minute)
		zhtest.AssertEqual(t, "myapp:mykey", capturedKey)
	})
}

func TestStorage_Delete(t *testing.T) {
	ctx := context.Background()

	t.Run("successful delete", func(t *testing.T) {
		client := &mockRedisClient{
			delFunc: func(ctx context.Context, keys ...string) *redis.IntCmd {
				cmd := redis.NewIntCmd(ctx, "DEL", keys)
				cmd.SetVal(1)
				return cmd
			},
		}
		s := New(client)

		err := s.Delete(ctx, "mykey")
		zhtest.AssertNoError(t, err)
	})

	t.Run("redis error", func(t *testing.T) {
		client := &mockRedisClient{
			delFunc: func(ctx context.Context, keys ...string) *redis.IntCmd {
				cmd := redis.NewIntCmd(ctx, "DEL", keys)
				cmd.SetErr(errors.New("connection refused"))
				return cmd
			},
		}
		s := New(client)

		err := s.Delete(ctx, "mykey")
		zhtest.AssertError(t, err)
	})

	t.Run("with prefix", func(t *testing.T) {
		var capturedKeys []string
		client := &mockRedisClient{
			delFunc: func(ctx context.Context, keys ...string) *redis.IntCmd {
				capturedKeys = keys
				return redis.NewIntCmd(ctx, "DEL", keys)
			},
		}
		s := New(client, Config{KeyPrefix: "myapp:"})

		_ = s.Delete(ctx, "mykey")
		zhtest.AssertLen(t, capturedKeys, 1)
		zhtest.AssertEqual(t, "myapp:mykey", capturedKeys[0])
	})
}

func TestStorage_Lock(t *testing.T) {
	ctx := context.Background()

	t.Run("lock acquired returns a token", func(t *testing.T) {
		var capturedTTL time.Duration
		var capturedValue any
		client := &mockRedisClient{
			setArgsFunc: func(ctx context.Context, key string, value any, args redis.SetArgs) *redis.StatusCmd {
				capturedTTL = args.TTL
				capturedValue = value
				cmd := redis.NewStatusCmd(ctx, "SET", key, value)
				cmd.SetVal("OK")
				return cmd
			},
		}
		s := New(client)

		token, acquired, err := s.Lock(ctx, "mykey", 30*time.Second)
		zhtest.AssertNoError(t, err)
		zhtest.AssertTrue(t, acquired)
		zhtest.AssertNotEqual(t, storage.LockToken(""), token)
		zhtest.AssertEqual(t, string(token), capturedValue)
		zhtest.AssertEqual(t, 30*time.Second, capturedTTL)
	})

	t.Run("zero ttl uses configured lock ttl", func(t *testing.T) {
		var capturedTTL time.Duration
		client := &mockRedisClient{
			setArgsFunc: func(ctx context.Context, key string, value any, args redis.SetArgs) *redis.StatusCmd {
				capturedTTL = args.TTL
				return redis.NewStatusCmd(ctx, "SET", key, value)
			},
		}
		s := New(client, Config{LockTTL: 5 * time.Minute})

		_, acquired, err := s.Lock(ctx, "mykey", 0)
		zhtest.AssertNoError(t, err)
		zhtest.AssertTrue(t, acquired)
		zhtest.AssertEqual(t, 5*time.Minute, capturedTTL)
	})

	t.Run("lock not acquired returns no token", func(t *testing.T) {
		client := &mockRedisClient{
			setArgsFunc: func(ctx context.Context, key string, value any, args redis.SetArgs) *redis.StatusCmd {
				cmd := redis.NewStatusCmd(ctx, "SET", key, value)
				cmd.SetErr(redis.Nil)
				return cmd
			},
		}
		s := New(client)

		token, acquired, err := s.Lock(ctx, "mykey", 30*time.Second)
		zhtest.AssertNoError(t, err)
		zhtest.AssertFalse(t, acquired)
		zhtest.AssertEqual(t, storage.LockToken(""), token)
	})

	t.Run("with prefix", func(t *testing.T) {
		var capturedKey string
		client := &mockRedisClient{
			setArgsFunc: func(ctx context.Context, key string, value any, args redis.SetArgs) *redis.StatusCmd {
				capturedKey = key
				return redis.NewStatusCmd(ctx, "SET", key, value)
			},
		}
		s := New(client, Config{KeyPrefix: "myapp:"})

		_, _, _ = s.Lock(ctx, "mykey", 30*time.Second)
		zhtest.AssertEqual(t, "myapp:lock:"+hashKey("mykey"), capturedKey)
	})
}

func TestStorage_Unlock(t *testing.T) {
	ctx := context.Background()

	t.Run("successful unlock", func(t *testing.T) {
		client := &mockRedisClient{
			evalFunc: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
				cmd := redis.NewCmd(ctx, "EVAL", script, keys, args)
				cmd.SetVal(int64(1))
				return cmd
			},
		}
		s := New(client)

		err := s.Unlock(ctx, "mykey", "token")
		zhtest.AssertNoError(t, err)
	})

	t.Run("stale token returns ErrLockNotHeld", func(t *testing.T) {
		client := &mockRedisClient{
			evalFunc: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
				cmd := redis.NewCmd(ctx, "EVAL", script, keys, args)
				cmd.SetVal(int64(0))
				return cmd
			},
		}
		s := New(client)

		err := s.Unlock(ctx, "mykey", "stale-token")
		zhtest.AssertErrorIs(t, err, storage.ErrLockNotHeld)
	})

	t.Run("redis error", func(t *testing.T) {
		client := &mockRedisClient{
			evalFunc: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
				cmd := redis.NewCmd(ctx, "EVAL", script, keys, args)
				cmd.SetErr(errors.New("connection refused"))
				return cmd
			},
		}
		s := New(client)

		err := s.Unlock(ctx, "mykey", "token")
		zhtest.AssertError(t, err)
	})

	t.Run("with prefix and token", func(t *testing.T) {
		var capturedKeys []string
		var capturedArgs []any
		client := &mockRedisClient{
			evalFunc: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
				capturedKeys = keys
				capturedArgs = args
				return redis.NewCmd(ctx, "EVAL", script, keys, args)
			},
		}
		s := New(client, Config{KeyPrefix: "myapp:"})

		_ = s.Unlock(ctx, "mykey", "token-123")
		zhtest.AssertLen(t, capturedKeys, 1)
		zhtest.AssertEqual(t, "myapp:lock:"+hashKey("mykey"), capturedKeys[0])
		zhtest.AssertLen(t, capturedArgs, 1)
		zhtest.AssertEqual(t, "token-123", capturedArgs[0])
	})
}

func TestStorage_ExpiredLeaseCannotBeReleasedByOldHolder(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	s := New(client, Config{KeyPrefix: "app:", LockTTL: time.Minute})
	ctx := context.Background()

	staleToken, acquired, err := s.Lock(ctx, "resource", time.Minute)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, acquired)

	// Simulate the lease expiring while the original holder still runs.
	mr.FastForward(2 * time.Minute)

	freshToken, acquired, err := s.Lock(ctx, "resource", time.Minute)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, acquired)
	zhtest.AssertNotEqual(t, staleToken, freshToken)

	// The old holder must not be able to release the new lease.
	err = s.Unlock(ctx, "resource", staleToken)
	zhtest.AssertErrorIs(t, err, storage.ErrLockNotHeld)

	// The new lease is still held.
	_, acquired, err = s.Lock(ctx, "resource", time.Minute)
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, acquired)

	// Only the current holder can release it.
	err = s.Unlock(ctx, "resource", freshToken)
	zhtest.AssertNoError(t, err)

	_, acquired, err = s.Lock(ctx, "resource", time.Minute)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, acquired)
}

func TestStorage_ConcurrentLocks(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	s := New(client, Config{KeyPrefix: "app:", LockTTL: time.Minute})
	ctx := context.Background()

	type result struct {
		token storage.LockToken
		err   error
	}

	const contenders = 10
	start := make(chan struct{})
	results := make(chan result, contenders)
	var wg sync.WaitGroup
	for range contenders {
		wg.Go(func() {
			<-start
			token, acquired, err := s.Lock(ctx, "resource", time.Minute)
			if err != nil {
				results <- result{err: err}
				return
			}
			if !acquired {
				token = ""
			}
			results <- result{token: token}
		})
	}
	close(start)
	wg.Wait()
	close(results)

	var holder storage.LockToken
	acquiredCount := 0
	for res := range results {
		zhtest.AssertNoError(t, res.err)
		if res.token != "" {
			acquiredCount++
			holder = res.token
		}
	}
	zhtest.AssertEqual(t, 1, acquiredCount)

	// A fabricated token cannot release the holder's lease.
	err := s.Unlock(ctx, "resource", "not-the-holder")
	zhtest.AssertErrorIs(t, err, storage.ErrLockNotHeld)

	// The holder can release it.
	err = s.Unlock(ctx, "resource", holder)
	zhtest.AssertNoError(t, err)
}

func TestStorage_TTL(t *testing.T) {
	ctx := context.Background()

	t.Run("key with TTL", func(t *testing.T) {
		client := &mockRedisClient{
			ttlFunc: func(ctx context.Context, key string) *redis.DurationCmd {
				cmd := redis.NewDurationCmd(ctx, time.Second, "TTL", key)
				cmd.SetVal(5 * time.Minute)
				return cmd
			},
		}
		s := New(client)

		ttl, err := s.TTL(ctx, "mykey")
		zhtest.AssertNoError(t, err)
		zhtest.AssertEqual(t, 5*time.Minute, ttl)
	})

	t.Run("key without TTL", func(t *testing.T) {
		client := &mockRedisClient{
			ttlFunc: func(ctx context.Context, key string) *redis.DurationCmd {
				cmd := redis.NewDurationCmd(ctx, time.Second, "TTL", key)
				cmd.SetVal(-1 * time.Second)
				return cmd
			},
		}
		s := New(client)

		ttl, err := s.TTL(ctx, "mykey")
		zhtest.AssertNoError(t, err)
		zhtest.AssertEqual(t, time.Duration(0), ttl)
	})

	t.Run("key not found", func(t *testing.T) {
		client := &mockRedisClient{
			ttlFunc: func(ctx context.Context, key string) *redis.DurationCmd {
				cmd := redis.NewDurationCmd(ctx, time.Second, "TTL", key)
				cmd.SetVal(-2 * time.Second)
				return cmd
			},
		}
		s := New(client)

		ttl, err := s.TTL(ctx, "mykey")
		zhtest.AssertNoError(t, err)
		zhtest.AssertEqual(t, time.Duration(0), ttl)
	})

	t.Run("with prefix", func(t *testing.T) {
		var capturedKey string
		client := &mockRedisClient{
			ttlFunc: func(ctx context.Context, key string) *redis.DurationCmd {
				capturedKey = key
				return redis.NewDurationCmd(ctx, time.Second, "TTL", key)
			},
		}
		s := New(client, Config{KeyPrefix: "myapp:"})

		_, _ = s.TTL(ctx, "mykey")
		zhtest.AssertEqual(t, "myapp:mykey", capturedKey)
	})
}

func TestStorage_Close(t *testing.T) {
	closed := false
	client := &mockRedisClient{
		closeFunc: func() error {
			closed = true
			return errors.New("connection error")
		},
	}
	s := New(client)

	zhtest.AssertNoError(t, s.Close())
	zhtest.AssertFalse(t, closed)
}

func TestStorage_InterfaceCompliance(t *testing.T) {
	client := &mockRedisClient{}
	s := New(client)

	t.Run("implements Storage", func(t *testing.T) {
		var _ storage.Storage = s
	})

	t.Run("implements Locker", func(t *testing.T) {
		var _ storage.Locker = s
	})

	t.Run("implements Inspector", func(t *testing.T) {
		var _ storage.Inspector = s
	})
}

func TestStorage_makeKey(t *testing.T) {
	t.Run("without prefix", func(t *testing.T) {
		s := New(&mockRedisClient{})
		key := s.makeKey("mykey")
		zhtest.AssertEqual(t, "mykey", key)
	})

	t.Run("with prefix", func(t *testing.T) {
		s := New(&mockRedisClient{}, Config{KeyPrefix: "app:"})
		key := s.makeKey("mykey")
		zhtest.AssertEqual(t, "app:mykey", key)
	})
}

func TestStorage_makeLockKey(t *testing.T) {
	t.Run("without prefix", func(t *testing.T) {
		s := New(&mockRedisClient{})
		key := s.makeLockKey("mykey")
		zhtest.AssertEqual(t, "lock:"+hashKey("mykey"), key)
	})

	t.Run("with prefix", func(t *testing.T) {
		s := New(&mockRedisClient{}, Config{KeyPrefix: "app:"})
		key := s.makeLockKey("mykey")
		zhtest.AssertEqual(t, "app:lock:"+hashKey("mykey"), key)
	})

	t.Run("reserved namespace", func(t *testing.T) {
		s := New(&mockRedisClient{})
		zhtest.AssertNotEqual(t, s.makeKey("mykey"), s.makeLockKey("mykey"))
		zhtest.AssertTrue(t, strings.HasPrefix(s.makeLockKey("mykey"), lockKeyPrefix))
	})
}

func TestStorage_DefaultConfig(t *testing.T) {
	cfg := DefaultConfig()
	zhtest.AssertEqual(t, defaultLockTTL, cfg.LockTTL)
	zhtest.AssertEqual(t, defaultMaxKeyLength, cfg.MaxKeyLength)
	zhtest.AssertEqual(t, "", cfg.KeyPrefix)
}

func TestStorage_NewValidation(t *testing.T) {
	zhtest.AssertPanicContains(t, func() { New(nil) }, "nil client")
	zhtest.AssertPanicContains(t, func() {
		New(&mockRedisClient{}, Config{}, Config{})
	}, "at most one config")
	zhtest.AssertPanicContains(t, func() {
		New(&mockRedisClient{}, Config{LockTTL: -time.Second})
	}, "LockTTL")
	zhtest.AssertPanicContains(t, func() {
		New(&mockRedisClient{}, Config{MaxKeyLength: 10})
	}, "MaxKeyLength")
}

func TestStorage_SetTTL(t *testing.T) {
	ctx := context.Background()

	t.Run("negative ttl", func(t *testing.T) {
		s := New(&mockRedisClient{})
		err := s.Set(ctx, "key", []byte("value"), -time.Second)
		zhtest.AssertError(t, err)
	})

	t.Run("zero ttl persists", func(t *testing.T) {
		var captured time.Duration
		client := &mockRedisClient{
			setFunc: func(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd {
				captured = expiration
				return redis.NewStatusCmd(ctx, "SET", key, value)
			},
		}
		s := New(client)

		zhtest.AssertNoError(t, s.Set(ctx, "key", []byte("value"), 0))
		zhtest.AssertEqual(t, time.Duration(0), captured)
	})
}

func TestStorage_KeyLengthCap(t *testing.T) {
	longKey := strings.Repeat("a", 100)
	s := New(&mockRedisClient{}, Config{MaxKeyLength: minKeyLength})

	key := s.makeKey(longKey)
	zhtest.AssertTrue(t, len(key) <= minKeyLength)
	zhtest.AssertEqual(t, key, s.makeKey(longKey))
	zhtest.AssertNotEqual(t, key, s.makeKey(longKey+"b"))
}

func TestStorage_JoinPrefix(t *testing.T) {
	zhtest.AssertEqual(t, "key", joinPrefix("", "key"))
	zhtest.AssertEqual(t, "app:key", joinPrefix("app", "key"))
	zhtest.AssertEqual(t, "app:key", joinPrefix("app:", "key"))
}
