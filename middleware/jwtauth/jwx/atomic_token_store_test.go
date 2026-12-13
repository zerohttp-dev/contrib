package jwtauth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.zerohttp.dev/zerohttp/v2/middleware/jwtauth"
	"go.zerohttp.dev/zerohttp/v2/storage"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

// atomicTestStorage is a thread-safe in-memory storage with Locker support.
type atomicTestStorage struct {
	mu           sync.Mutex
	data         map[string][]byte
	ttls         map[string]time.Duration
	locks        map[string]storage.LockToken
	lockErr      error
	getErr       error
	setErr       error
	failSetKey   string
	getDelay     time.Duration
	unlockCalled bool
	unlockCtxErr error
}

func newAtomicTestStorage() *atomicTestStorage {
	return &atomicTestStorage{
		data:  make(map[string][]byte),
		ttls:  make(map[string]time.Duration),
		locks: make(map[string]storage.LockToken),
	}
}

func assertNoLocks(t *testing.T, backend *atomicTestStorage) {
	t.Helper()
	backend.mu.Lock()
	held := len(backend.locks)
	backend.mu.Unlock()
	zhtest.AssertEqual(t, 0, held)
}

func (m *atomicTestStorage) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if m.getDelay > 0 {
		time.Sleep(m.getDelay)
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.getErr != nil {
		return nil, false, m.getErr
	}
	val, ok := m.data[key]
	return val, ok, nil
}

func (m *atomicTestStorage) Set(ctx context.Context, key string, val []byte, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.setErr != nil {
		return m.setErr
	}
	if m.failSetKey != "" && key == m.failSetKey {
		return errors.New("write unavailable")
	}
	m.data[key] = val
	m.ttls[key] = ttl
	return nil
}

func (m *atomicTestStorage) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, key)
	return nil
}

func (m *atomicTestStorage) Close() error {
	return nil
}

func (m *atomicTestStorage) Lock(ctx context.Context, key string, _ time.Duration) (storage.LockToken, bool, error) {
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lockErr != nil {
		return "", false, m.lockErr
	}
	if _, exists := m.locks[key]; exists {
		return "", false, nil
	}
	token := storage.LockToken("lock-" + key)
	m.locks[key] = token
	return token, true, nil
}

func (m *atomicTestStorage) Unlock(ctx context.Context, key string, token storage.LockToken) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unlockCalled = true
	m.unlockCtxErr = ctx.Err()
	if m.unlockCtxErr != nil {
		return m.unlockCtxErr
	}
	if m.locks[key] != token {
		return storage.ErrLockNotHeld
	}
	delete(m.locks, key)
	return nil
}

var (
	_ storage.Storage        = (*atomicTestStorage)(nil)
	_ storage.Locker         = (*atomicTestStorage)(nil)
	_ jwtauth.ConsumingStore = (*AtomicTokenStore)(nil)
)

func TestNewAtomicTokenStore(t *testing.T) {
	keySet := createTestKeySet(t)

	t.Run("valid configuration", func(t *testing.T) {
		store := NewAtomicTokenStore(Config{
			KeySet:  keySet,
			Storage: newAtomicTestStorage(),
		})
		zhtest.AssertNotNil(t, store)
	})

	t.Run("storage without locker panics", func(t *testing.T) {
		zhtest.AssertPanicContains(t, func() {
			NewAtomicTokenStore(Config{
				KeySet:  keySet,
				Storage: newTestStorage(),
			})
		}, "storage.Locker")
	})
}

func TestAtomicTokenStore_Consume(t *testing.T) {
	backend := newAtomicTestStorage()
	store := NewAtomicTokenStore(Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	ctx := context.Background()
	exp := time.Now().Add(time.Hour).Truncate(time.Second)
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"sid": "session-id",
		"exp": float64(exp.Unix()),
	}

	consumed, err := store.Consume(ctx, claims)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, consumed)

	consumed, err = store.Consume(ctx, claims)
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, consumed)

	revoked, err := store.IsRevoked(ctx, claims)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, revoked)

	zhtest.AssertTrue(t, backend.data["jwt:token:user123:token-id"] != nil)
	zhtest.AssertTrue(t, backend.data["jwt:session:session-id"] == nil)
	tokenTTL := backend.ttls["jwt:token:user123:token-id"]
	zhtest.AssertTrue(t, tokenTTL > 59*time.Minute && tokenTTL <= time.Hour)
	assertNoLocks(t, backend)
}

func TestAtomicTokenStore_ConsumeAlreadyRevoked(t *testing.T) {
	store := NewAtomicTokenStore(Config{
		KeySet:  createTestKeySet(t),
		Storage: newAtomicTestStorage(),
	})
	ctx := context.Background()
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"exp": float64(time.Now().Add(time.Hour).Unix()),
	}

	zhtest.AssertNoError(t, store.Revoke(ctx, claims))

	consumed, err := store.Consume(ctx, claims)
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, consumed)
}

func TestAtomicTokenStore_ConsumeConcurrent(t *testing.T) {
	backend := newAtomicTestStorage()
	backend.getDelay = 10 * time.Millisecond
	store := NewAtomicTokenStore(Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"sid": "session-id",
		"exp": float64(time.Now().Add(time.Hour).Unix()),
	}

	const callers = 20
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make(chan bool, callers)
	inProgress := make(chan struct{}, callers)
	for range callers {
		wg.Go(func() {
			<-start
			consumed, err := store.Consume(context.Background(), claims)
			if err != nil {
				if !errors.Is(err, jwtauth.ErrConsumeInProgress) {
					t.Errorf("Consume: %v", err)
				}
				inProgress <- struct{}{}
			}
			results <- consumed
		})
	}
	close(start)
	wg.Wait()
	close(results)
	close(inProgress)

	winners := 0
	for consumed := range results {
		if consumed {
			winners++
		}
	}
	zhtest.AssertEqual(t, 1, winners)
	zhtest.AssertTrue(t, len(inProgress) > 0)
	assertNoLocks(t, backend)
}

func TestAtomicTokenStore_ConsumeSharedSessionSequential(t *testing.T) {
	store := NewAtomicTokenStore(Config{
		KeySet:  createTestKeySet(t),
		Storage: newAtomicTestStorage(),
	})
	exp := float64(time.Now().Add(time.Hour).Unix())
	first := map[string]any{
		"sub": "user123",
		"jti": "jti-1",
		"sid": "session-id",
		"exp": exp,
	}
	second := map[string]any{
		"sub": "user123",
		"jti": "jti-2",
		"sid": "session-id",
		"exp": exp,
	}

	consumed, err := store.Consume(context.Background(), first)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, consumed)

	// Consume revokes only the presented token, so another token in the same
	// session remains consumable.
	consumed, err = store.Consume(context.Background(), second)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, consumed)
}

func TestAtomicTokenStore_ConsumeSharedSessionConcurrent(t *testing.T) {
	backend := newAtomicTestStorage()
	backend.getDelay = 20 * time.Millisecond
	store := NewAtomicTokenStore(Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	exp := float64(time.Now().Add(time.Hour).Unix())
	claims := []map[string]any{
		{"sub": "user123", "jti": "jti-1", "sid": "session-id", "exp": exp},
		{"sub": "user123", "jti": "jti-2", "sid": "session-id", "exp": exp},
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	results := make(chan bool, len(claims))
	for _, c := range claims {
		wg.Go(func() {
			<-start
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				consumed, err := store.Consume(context.Background(), c)
				if errors.Is(err, jwtauth.ErrConsumeInProgress) {
					time.Sleep(time.Millisecond)
					continue
				}
				if err != nil {
					t.Errorf("Consume: %v", err)
					results <- false
					return
				}
				results <- consumed
				return
			}
			t.Errorf("Consume did not finish before the deadline")
			results <- false
		})
	}
	close(start)
	wg.Wait()
	close(results)

	// Tokens in one session share the consume lock but each token is revoked
	// independently, so both callers eventually consume their own token.
	winners := 0
	for consumed := range results {
		if consumed {
			winners++
		}
	}
	zhtest.AssertEqual(t, len(claims), winners)
	assertNoLocks(t, backend)
}

func TestAtomicTokenStore_ConsumeTokenMarkerFailure(t *testing.T) {
	backend := newAtomicTestStorage()
	backend.failSetKey = "jwt:token:user123:token-id"
	store := NewAtomicTokenStore(Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"sid": "session-id",
		"exp": float64(time.Now().Add(time.Hour).Unix()),
	}

	consumed, err := store.Consume(context.Background(), claims)
	zhtest.AssertErrorContains(t, err, "failed to revoke token")
	zhtest.AssertFalse(t, consumed)
	zhtest.AssertTrue(t, backend.data["jwt:session:session-id"] == nil)
	zhtest.AssertTrue(t, backend.data["jwt:token:user123:token-id"] == nil)
	assertNoLocks(t, backend)
}

func TestAtomicTokenStore_ConsumeIncompleteClaims(t *testing.T) {
	exp := float64(time.Now().Add(time.Hour).Unix())

	t.Run("missing exp", func(t *testing.T) {
		store := NewAtomicTokenStore(Config{
			KeySet:  createTestKeySet(t),
			Storage: newAtomicTestStorage(),
		})

		consumed, err := store.Consume(context.Background(), map[string]any{
			"sub": "user123",
			"jti": "token-id",
		})
		zhtest.AssertFalse(t, consumed)
		zhtest.AssertTrue(t, errors.Is(err, jwtauth.ErrTokenNotConsumable))
	})

	t.Run("expired exp", func(t *testing.T) {
		store := NewAtomicTokenStore(Config{
			KeySet:  createTestKeySet(t),
			Storage: newAtomicTestStorage(),
		})

		consumed, err := store.Consume(context.Background(), map[string]any{
			"sub": "user123",
			"jti": "token-id",
			"exp": float64(time.Now().Add(-time.Minute).Unix()),
		})
		zhtest.AssertNoError(t, err)
		zhtest.AssertFalse(t, consumed)
	})

	t.Run("empty key and sid", func(t *testing.T) {
		store := NewAtomicTokenStore(Config{
			KeySet:       createTestKeySet(t),
			Storage:      newAtomicTestStorage(),
			TokenKeyFunc: func(map[string]any) string { return "" },
		})

		consumed, err := store.Consume(context.Background(), map[string]any{
			"sub": "user123",
			"exp": exp,
		})
		zhtest.AssertFalse(t, consumed)
		zhtest.AssertTrue(t, errors.Is(err, jwtauth.ErrTokenNotConsumable))
	})
}

func TestAtomicTokenStore_ConsumeWithoutTokenKey(t *testing.T) {
	backend := newAtomicTestStorage()
	store := NewAtomicTokenStore(Config{
		KeySet:       createTestKeySet(t),
		Storage:      backend,
		TokenKeyFunc: func(map[string]any) string { return "" },
	})
	exp := time.Now().Add(time.Hour).Truncate(time.Second)
	claims := map[string]any{
		"sub": "user123",
		"sid": "session-id",
		"exp": float64(exp.Unix()),
	}

	// Consume revokes the token identified by the claims, so a missing token
	// key cannot be replaced by revoking the whole session.
	consumed, err := store.Consume(context.Background(), claims)
	zhtest.AssertFalse(t, consumed)
	zhtest.AssertTrue(t, errors.Is(err, jwtauth.ErrTokenNotConsumable))
	zhtest.AssertTrue(t, backend.data["jwt:session:session-id"] == nil)
	assertNoLocks(t, backend)
}

func TestAtomicTokenStore_ConsumeKeyOnly(t *testing.T) {
	backend := newAtomicTestStorage()
	store := NewAtomicTokenStore(Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	exp := time.Now().Add(time.Hour).Truncate(time.Second)
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"exp": float64(exp.Unix()),
	}

	consumed, err := store.Consume(context.Background(), claims)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, consumed)
	zhtest.AssertTrue(t, backend.data["jwt:token:user123:token-id"] != nil)
	ttl := backend.ttls["jwt:token:user123:token-id"]
	zhtest.AssertTrue(t, ttl > 59*time.Minute && ttl <= time.Hour)
	assertNoLocks(t, backend)
}

func TestAtomicTokenStore_ConsumeTokenRevokedWithSession(t *testing.T) {
	backend := newAtomicTestStorage()
	store := NewAtomicTokenStore(Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	ctx := context.Background()
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"sid": "session-id",
		"exp": float64(time.Now().Add(time.Hour).Unix()),
	}

	zhtest.AssertNoError(t, store.adapter.RevokeToken(ctx, "user123:token-id", time.Hour))

	consumed, err := store.Consume(ctx, claims)
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, consumed)
	zhtest.AssertTrue(t, backend.data["jwt:session:session-id"] == nil)
	assertNoLocks(t, backend)
}

func TestAtomicTokenStore_ConsumeLockKey(t *testing.T) {
	store := NewAtomicTokenStore(Config{
		KeySet:  createTestKeySet(t),
		Storage: newAtomicTestStorage(),
	})

	shared := store.consumeLockKey("user123:jti1", "session-id")
	zhtest.AssertEqual(t, shared, store.consumeLockKey("user123:jti2", "session-id"))
	zhtest.AssertFalse(t, store.consumeLockKey("user123:jti1", "") == store.consumeLockKey("user123:jti2", ""))
}

func TestClaimExpiration(t *testing.T) {
	exp := time.Now().Add(time.Hour).Truncate(time.Second)

	tests := []struct {
		name  string
		value any
	}{
		{"int64", exp.Unix()},
		{"int", int(exp.Unix())},
		{"float64", float64(exp.Unix())},
		{"json.Number int", json.Number(fmt.Sprintf("%d", exp.Unix()))},
		{"json.Number float", json.Number(fmt.Sprintf("%d.0", exp.Unix()))},
		{"time.Time", exp},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := claimExpiration(map[string]any{"exp": tt.value})
			zhtest.AssertTrue(t, ok)
			zhtest.AssertTrue(t, got.Equal(exp))
		})
	}

	_, ok := claimExpiration(map[string]any{})
	zhtest.AssertFalse(t, ok)
	_, ok = claimExpiration(map[string]any{"exp": "invalid"})
	zhtest.AssertFalse(t, ok)
}

func TestAtomicTokenStore_ConsumeExpiredOperationDoesNotUnlock(t *testing.T) {
	oldTimeout := consumeTimeout
	consumeTimeout = 100 * time.Millisecond
	defer func() { consumeTimeout = oldTimeout }()

	backend := newAtomicTestStorage()
	backend.getDelay = 500 * time.Millisecond
	store := NewAtomicTokenStore(Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"sid": "session-id",
		"exp": float64(time.Now().Add(time.Hour).Unix()),
	}

	consumed, err := store.Consume(context.Background(), claims)
	zhtest.AssertFalse(t, consumed)
	zhtest.AssertErrorContains(t, err, "failed to check session revocation")

	lockKey := store.adapter.sessionKey("session-id") + ":consume-lock"
	backend.mu.Lock()
	_, held := backend.locks[lockKey]
	unlockCalled := backend.unlockCalled
	backend.mu.Unlock()
	zhtest.AssertTrue(t, held)
	zhtest.AssertFalse(t, unlockCalled)
}

func TestConsumeTimeoutInvariant(t *testing.T) {
	zhtest.AssertTrue(t, consumeTimeout+consumeUnlockTimeout < consumeLockTTL)
}

func TestAtomicTokenStore_ConsumeLockInProgress(t *testing.T) {
	backend := newAtomicTestStorage()
	store := NewAtomicTokenStore(Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"sid": "session-id",
		"exp": float64(time.Now().Add(time.Hour).Unix()),
	}

	lockKey := store.adapter.sessionKey("session-id") + ":consume-lock"
	backend.locks[lockKey] = storage.LockToken("held-by-another-caller")

	consumed, err := store.Consume(context.Background(), claims)
	zhtest.AssertFalse(t, consumed)
	zhtest.AssertTrue(t, errors.Is(err, jwtauth.ErrConsumeInProgress))

	backend.mu.Lock()
	_, held := backend.locks[lockKey]
	backend.mu.Unlock()
	zhtest.AssertTrue(t, held)
}

func TestAtomicTokenStore_ConsumeErrors(t *testing.T) {
	exp := float64(time.Now().Add(time.Hour).Unix())
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"sid": "session-id",
		"exp": exp,
	}

	t.Run("lock error", func(t *testing.T) {
		backend := newAtomicTestStorage()
		backend.lockErr = errors.New("lock unavailable")
		store := NewAtomicTokenStore(Config{KeySet: createTestKeySet(t), Storage: backend})

		consumed, err := store.Consume(context.Background(), claims)
		zhtest.AssertFalse(t, consumed)
		zhtest.AssertErrorContains(t, err, "failed to lock token for consumption")
		assertNoLocks(t, backend)
	})

	t.Run("session check error", func(t *testing.T) {
		backend := newAtomicTestStorage()
		backend.getErr = errors.New("read unavailable")
		store := NewAtomicTokenStore(Config{KeySet: createTestKeySet(t), Storage: backend})

		consumed, err := store.Consume(context.Background(), claims)
		zhtest.AssertFalse(t, consumed)
		zhtest.AssertErrorContains(t, err, "failed to check session revocation")
		assertNoLocks(t, backend)
	})

	t.Run("token check error", func(t *testing.T) {
		backend := newAtomicTestStorage()
		backend.getErr = errors.New("read unavailable")
		store := NewAtomicTokenStore(Config{KeySet: createTestKeySet(t), Storage: backend})
		noSession := map[string]any{
			"sub": "user123",
			"jti": "token-id",
			"exp": exp,
		}

		consumed, err := store.Consume(context.Background(), noSession)
		zhtest.AssertFalse(t, consumed)
		zhtest.AssertErrorContains(t, err, "failed to check token revocation")
		assertNoLocks(t, backend)
	})

	t.Run("token revoke error", func(t *testing.T) {
		backend := newAtomicTestStorage()
		backend.setErr = errors.New("write unavailable")
		store := NewAtomicTokenStore(Config{KeySet: createTestKeySet(t), Storage: backend})
		noSession := map[string]any{
			"sub": "user123",
			"jti": "token-id",
			"exp": exp,
		}

		consumed, err := store.Consume(context.Background(), noSession)
		zhtest.AssertFalse(t, consumed)
		zhtest.AssertErrorContains(t, err, "failed to revoke token")
		assertNoLocks(t, backend)
	})
}

func TestAtomicTokenStore_ConsumeDetachesFromCanceledContext(t *testing.T) {
	backend := newAtomicTestStorage()
	store := NewAtomicTokenStore(Config{
		KeySet:  createTestKeySet(t),
		Storage: backend,
	})
	claims := map[string]any{
		"sub": "user123",
		"jti": "token-id",
		"sid": "session-id",
		"exp": float64(time.Now().Add(time.Hour).Unix()),
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	consumed, err := store.Consume(ctx, claims)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, consumed)

	backend.mu.Lock()
	unlockErr := backend.unlockCtxErr
	backend.mu.Unlock()
	zhtest.AssertNoError(t, unlockErr)
}
