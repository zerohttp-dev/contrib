package redis

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"go.zerohttp.dev/zerohttp/v2/middleware/idempotency"
	"go.zerohttp.dev/zerohttp/v2/storage"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func setupTestRedis(t *testing.T) (*miniredis.Miniredis, Client) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})
	return mr, client
}

func TestNewStore(t *testing.T) {
	_, client := setupTestRedis(t)
	store := New(client, Config{KeyPrefix: "test"})

	zhtest.AssertNotNil(t, store)
	zhtest.AssertEqual(t, "test", store.keyPrefix)
	zhtest.AssertEqual(t, 30*time.Second, store.lockTTL)
}

func TestNewStore_Defaults(t *testing.T) {
	_, client := setupTestRedis(t)
	store := New(client)

	zhtest.AssertNotNil(t, store)
	zhtest.AssertEqual(t, defaultKeyPrefix, store.keyPrefix)
	zhtest.AssertEqual(t, 30*time.Second, store.lockTTL)
}

func TestNewStore_WithLockTTL(t *testing.T) {
	_, client := setupTestRedis(t)
	store := New(client, Config{KeyPrefix: "test", LockTTL: 10 * time.Second})

	zhtest.AssertNotNil(t, store)
	zhtest.AssertEqual(t, "test", store.keyPrefix)
	zhtest.AssertEqual(t, 10*time.Second, store.lockTTL)
}

func TestStore_SetAndGet(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	store := New(client, Config{KeyPrefix: "idemp"})
	ctx := context.Background()

	record := idempotency.Record{
		StatusCode: 200,
		Headers:    []string{"Content-Type", "application/json"},
		Body:       []byte(`{"success":true}`),
		CreatedAt:  time.Now().UTC(),
	}

	// Set the record
	err := store.Set(ctx, "key1", record, time.Hour)
	zhtest.AssertNoError(t, err)

	// Get the record
	retrieved, found, err := store.Get(ctx, "key1")
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, found)
	zhtest.AssertEqual(t, record.StatusCode, retrieved.StatusCode)
	zhtest.AssertDeepEqual(t, record.Headers, retrieved.Headers)
	zhtest.AssertDeepEqual(t, record.Body, retrieved.Body)
}

func TestStore_Get_NotFound(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	store := New(client, Config{KeyPrefix: "idemp"})
	ctx := context.Background()

	retrieved, found, err := store.Get(ctx, "nonexistent")
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, found)
	zhtest.AssertEqual(t, 0, retrieved.StatusCode)
}

func TestStore_Set_WithTTL(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	store := New(client, Config{KeyPrefix: "idemp"})
	ctx := context.Background()

	record := idempotency.Record{
		StatusCode: 201,
		Body:       []byte(`created`),
	}

	// Set with short TTL
	err := store.Set(ctx, "key2", record, time.Minute)
	zhtest.AssertNoError(t, err)

	// Should exist immediately
	_, found, err := store.Get(ctx, "key2")
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, found)

	// Fast-forward time in miniredis
	mr.FastForward(2 * time.Minute)

	// Should not exist after TTL
	_, found, err = store.Get(ctx, "key2")
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, found)
}

func TestStore_Lock(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	store := New(client, Config{KeyPrefix: "idemp"})
	ctx := context.Background()

	// First lock should succeed and return a lease token
	token1, acquired, err := store.Lock(ctx, "resource1")
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, acquired)
	zhtest.AssertNotEqual(t, storage.LockToken(""), token1)

	// Second lock should fail (already locked) and return no token
	token2, acquired, err := store.Lock(ctx, "resource1")
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, acquired)
	zhtest.AssertEqual(t, storage.LockToken(""), token2)

	// Different resource should succeed
	token3, acquired, err := store.Lock(ctx, "resource2")
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, acquired)
	zhtest.AssertNotEqual(t, storage.LockToken(""), token3)
}

func TestStore_Unlock(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	store := New(client, Config{KeyPrefix: "idemp"})
	ctx := context.Background()

	// Acquire lock
	token, acquired, err := store.Lock(ctx, "resource")
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, acquired)

	// Unlock with the matching token
	err = store.Unlock(ctx, "resource", token)
	zhtest.AssertNoError(t, err)

	// Should be able to lock again
	_, acquired, err = store.Lock(ctx, "resource")
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, acquired)
}

func TestStore_UnlockStaleToken(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	store := New(client, Config{KeyPrefix: "idemp", LockTTL: time.Minute})
	ctx := context.Background()

	token, acquired, err := store.Lock(ctx, "resource")
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, acquired)

	err = store.Unlock(ctx, "resource", "not-the-holder")
	zhtest.AssertErrorIs(t, err, storage.ErrLockNotHeld)

	// The original lease is still held.
	_, acquired, err = store.Lock(ctx, "resource")
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, acquired)

	err = store.Unlock(ctx, "resource", token)
	zhtest.AssertNoError(t, err)
}

func TestStore_ExpiredLeaseCannotBeReleasedByOldHolder(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	store := New(client, Config{KeyPrefix: "idemp", LockTTL: time.Minute})
	ctx := context.Background()

	staleToken, acquired, err := store.Lock(ctx, "resource")
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, acquired)

	// Simulate the lease expiring while the original holder still runs.
	mr.FastForward(2 * time.Minute)

	freshToken, acquired, err := store.Lock(ctx, "resource")
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, acquired)
	zhtest.AssertNotEqual(t, staleToken, freshToken)

	// The old holder must not be able to release the new lease.
	err = store.Unlock(ctx, "resource", staleToken)
	zhtest.AssertErrorIs(t, err, storage.ErrLockNotHeld)

	// The new lease is still held.
	_, acquired, err = store.Lock(ctx, "resource")
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, acquired)

	// Only the current holder can release it.
	err = store.Unlock(ctx, "resource", freshToken)
	zhtest.AssertNoError(t, err)

	_, acquired, err = store.Lock(ctx, "resource")
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, acquired)
}

func TestStore_LockTTL(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	// Create store with short lock TTL
	store := New(client, Config{KeyPrefix: "idemp", LockTTL: time.Minute})
	ctx := context.Background()

	// Acquire lock
	_, acquired, err := store.Lock(ctx, "resource")
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, acquired)

	// Should not be able to lock (still held)
	_, acquired, err = store.Lock(ctx, "resource")
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, acquired)

	// Fast-forward time in miniredis
	mr.FastForward(2 * time.Minute)

	// Should be able to acquire lock now
	_, acquired, err = store.Lock(ctx, "resource")
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, acquired)
}

func TestStore_KeyPrefix(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	store := New(client, Config{KeyPrefix: "myprefix"})
	ctx := context.Background()

	record := idempotency.Record{
		StatusCode: 200,
		Body:       []byte(`ok`),
	}

	err := store.Set(ctx, "mykey", record, time.Hour)
	zhtest.AssertNoError(t, err)

	// Verify key exists with prefix in Redis
	exists := mr.Exists("myprefix:mykey")
	zhtest.AssertTrue(t, exists)
}

func TestStore_NoPrefix(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	store := New(client, Config{NoPrefix: true})
	ctx := context.Background()

	record := idempotency.Record{
		StatusCode: 200,
		Body:       []byte(`ok`),
	}

	err := store.Set(ctx, "mykey", record, time.Hour)
	zhtest.AssertNoError(t, err)

	// Verify key exists without prefix in Redis
	exists := mr.Exists("mykey")
	zhtest.AssertTrue(t, exists)
}

func TestStore_Get_InvalidData(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	store := New(client, Config{KeyPrefix: "idemp"})
	ctx := context.Background()

	// Set invalid JSON directly in Redis
	err := client.Set(ctx, "idemp:badkey", "not-json", time.Hour).Err()
	zhtest.AssertNoError(t, err)

	// Get should return error for invalid data
	_, found, err := store.Get(ctx, "badkey")
	zhtest.AssertError(t, err)
	zhtest.AssertFalse(t, found)
}

func TestStore_ConcurrentLocks(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	store := New(client, Config{KeyPrefix: "idemp"})
	ctx := context.Background()

	// First caller acquires the lease.
	holderToken, acquired, err := store.Lock(ctx, "concurrent")
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, acquired)

	// Concurrent lock attempts must all fail and receive no token.
	type result struct {
		token    storage.LockToken
		acquired bool
		err      error
	}
	const contenders = 10
	start := make(chan struct{})
	results := make(chan result, contenders)
	var wg sync.WaitGroup
	for range contenders {
		wg.Go(func() {
			<-start
			token, acquired, err := store.Lock(ctx, "concurrent")
			results <- result{token: token, acquired: acquired, err: err}
		})
	}
	close(start)
	wg.Wait()
	close(results)
	for res := range results {
		zhtest.AssertNoError(t, res.err)
		zhtest.AssertFalse(t, res.acquired)
		zhtest.AssertEqual(t, storage.LockToken(""), res.token)
	}

	// Only the current holder can release the lease.
	err = store.Unlock(ctx, "concurrent", "not-the-holder")
	zhtest.AssertErrorIs(t, err, storage.ErrLockNotHeld)

	err = store.Unlock(ctx, "concurrent", holderToken)
	zhtest.AssertNoError(t, err)

	// After unlock, one caller should succeed.
	_, acquired, err = store.Lock(ctx, "concurrent")
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, acquired)
}

func TestStore_DefaultConfig(t *testing.T) {
	cfg := DefaultConfig()
	zhtest.AssertEqual(t, defaultKeyPrefix, cfg.KeyPrefix)
	zhtest.AssertEqual(t, defaultLockTTL, cfg.LockTTL)
	zhtest.AssertEqual(t, defaultMaxKeyLength, cfg.MaxKeyLength)
}

func TestStore_NewValidation(t *testing.T) {
	_, client := setupTestRedis(t)

	zhtest.AssertPanicContains(t, func() { New(nil) }, "nil client")
	zhtest.AssertPanicContains(t, func() {
		New(client, Config{}, Config{})
	}, "at most one config")
	zhtest.AssertPanicContains(t, func() {
		New(client, Config{LockTTL: -time.Second})
	}, "LockTTL")
	zhtest.AssertPanicContains(t, func() {
		New(client, Config{MaxKeyLength: 10})
	}, "MaxKeyLength")
}

func TestStore_SetTTL(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	store := New(client, Config{KeyPrefix: "idemp"})
	ctx := context.Background()

	err := store.Set(ctx, "negative", idempotency.Record{}, -time.Second)
	zhtest.AssertError(t, err)

	err = store.Set(ctx, "zero", idempotency.Record{}, 0)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, mr.Exists("idemp:zero"))
	zhtest.AssertEqual(t, time.Duration(0), mr.TTL("idemp:zero"))
}

func TestStore_KeyLengthCap(t *testing.T) {
	_, client := setupTestRedis(t)
	store := New(client, Config{MaxKeyLength: minKeyLength})

	longKey := strings.Repeat("a", 100)
	key := store.makeKey(longKey)
	zhtest.AssertTrue(t, len(key) <= minKeyLength)
	zhtest.AssertEqual(t, key, store.makeKey(longKey))
	zhtest.AssertNotEqual(t, key, store.makeKey(longKey+"b"))
}

func TestStore_LockKeyNamespace(t *testing.T) {
	_, client := setupTestRedis(t)
	store := New(client)

	zhtest.AssertNotEqual(t, store.makeKey("mykey"), store.makeLockKey("mykey"))
	zhtest.AssertTrue(t, strings.HasPrefix(store.makeLockKey("mykey"), defaultKeyPrefix+lockKeyPrefix))
}

func TestStore_Close(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	store := New(client, Config{KeyPrefix: "idemp"})
	ctx := context.Background()

	zhtest.AssertNoError(t, store.Close())
	// The store does not own the client, so the client must still work.
	zhtest.AssertNoError(t, store.Set(ctx, "after-close", idempotency.Record{}, time.Hour))
}

func TestStore_CrossSchemaWithCoreCodec(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	store := New(client, Config{KeyPrefix: "idemp"})
	ctx := context.Background()
	record := idempotency.Record{
		StatusCode: http.StatusCreated,
		Headers:    []string{"Content-Type", "application/json"},
		Body:       []byte(`{"ok":true}`),
		CreatedAt:  time.Date(2024, 5, 1, 12, 0, 0, 0, time.UTC),
	}

	// A record written by the core idempotency adapter must decode in the
	// Redis store without losing any field.
	coreBytes, err := idempotency.JSONCodec{}.Marshal(record)
	zhtest.AssertNoError(t, err)
	zhtest.AssertNoError(t, mr.Set("idemp:cross-key", string(coreBytes)))

	got, found, err := store.Get(ctx, "cross-key")
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, found)
	zhtest.AssertDeepEqual(t, record, got)

	// A record written by the Redis store must decode in the core
	// idempotency adapter without losing any field.
	zhtest.AssertNoError(t, store.Set(ctx, "cross-key-2", record, time.Minute))
	raw, err := mr.Get("idemp:cross-key-2")
	zhtest.AssertNoError(t, err)

	var decoded idempotency.Record
	zhtest.AssertNoError(t, idempotency.JSONCodec{}.Unmarshal([]byte(raw), &decoded))
	zhtest.AssertDeepEqual(t, record, decoded)
}

var errRedisUnavailable = errors.New("redis unavailable")

// errorClient fails every Redis command, so the store's error paths can be
// exercised without a live server.
type errorClient struct{}

func (errorClient) Get(context.Context, string) *redis.StringCmd {
	return redis.NewStringResult("", errRedisUnavailable)
}

func (errorClient) Set(context.Context, string, any, time.Duration) *redis.StatusCmd {
	return redis.NewStatusResult("", errRedisUnavailable)
}

func (errorClient) SetArgs(context.Context, string, any, redis.SetArgs) *redis.StatusCmd {
	return redis.NewStatusResult("", errRedisUnavailable)
}

func (errorClient) Del(context.Context, ...string) *redis.IntCmd {
	return redis.NewIntResult(0, errRedisUnavailable)
}

func (errorClient) Eval(context.Context, string, []string, ...any) *redis.Cmd {
	return redis.NewCmdResult(nil, errRedisUnavailable)
}

func TestStore_Delete(t *testing.T) {
	mr, client := setupTestRedis(t)
	defer mr.Close()

	store := New(client, Config{KeyPrefix: "idemp"})
	ctx := context.Background()

	zhtest.AssertNoError(t, store.Set(ctx, "delete-me", idempotency.Record{}, time.Hour))
	zhtest.AssertTrue(t, mr.Exists("idemp:delete-me"))

	zhtest.AssertNoError(t, store.Delete(ctx, "delete-me"))
	zhtest.AssertFalse(t, mr.Exists("idemp:delete-me"))
}

func TestStore_ErrorPaths(t *testing.T) {
	store := New(errorClient{})
	ctx := context.Background()

	_, _, err := store.Get(ctx, "key")
	zhtest.AssertErrorIs(t, err, errRedisUnavailable)

	err = store.Set(ctx, "key", idempotency.Record{}, 0)
	zhtest.AssertErrorIs(t, err, errRedisUnavailable)

	err = store.Delete(ctx, "key")
	zhtest.AssertErrorIs(t, err, errRedisUnavailable)

	token, acquired, err := store.Lock(ctx, "key")
	zhtest.AssertErrorIs(t, err, errRedisUnavailable)
	zhtest.AssertFalse(t, acquired)
	zhtest.AssertEqual(t, storage.LockToken(""), token)

	err = store.Unlock(ctx, "key", "token")
	zhtest.AssertErrorIs(t, err, errRedisUnavailable)
}

func TestCapKeyTruncatesDigest(t *testing.T) {
	got := capKey(strings.Repeat("a", 100), 10)
	zhtest.AssertEqual(t, 10, len(got))
	zhtest.AssertTrue(t, strings.HasPrefix(got, keyHashPrefix))
}
