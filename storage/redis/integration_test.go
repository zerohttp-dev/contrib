//go:build integration

package redis

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"go.zerohttp.dev/zerohttp/v2/zhtest"
)

func integrationClient(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("set REDIS_ADDR to run Redis integration tests")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func integrationKey(name string) string {
	return fmt.Sprintf("zerohttp-it:%s:%d", name, time.Now().UnixNano())
}

func TestIntegration_Storage(t *testing.T) {
	s := New(integrationClient(t))
	ctx := context.Background()
	key := integrationKey("storage")

	zhtest.AssertNoError(t, s.Set(ctx, key, []byte("value"), time.Minute))
	value, found, err := s.Get(ctx, key)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, found)
	zhtest.AssertEqual(t, "value", string(value))

	ttl, err := s.TTL(ctx, key)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, ttl > 0 && ttl <= time.Minute)

	claimKey := integrationKey("storage-claim")
	claimed, err := s.Claim(ctx, claimKey, []byte("first"), time.Minute)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, claimed)
	claimed, err = s.Claim(ctx, claimKey, []byte("second"), time.Minute)
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, claimed)
	value, found, err = s.Get(ctx, claimKey)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, found)
	zhtest.AssertEqual(t, "first", string(value))

	lockKey := integrationKey("storage-lock")
	token, locked, err := s.Lock(ctx, lockKey, time.Minute)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, locked)
	zhtest.AssertNotEmpty(t, token)

	_, locked, err = s.Lock(ctx, lockKey, time.Minute)
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, locked)

	zhtest.AssertNoError(t, s.Unlock(ctx, lockKey, token))

	zhtest.AssertNoError(t, s.Delete(ctx, key))
	_, found, err = s.Get(ctx, key)
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, found)
}
