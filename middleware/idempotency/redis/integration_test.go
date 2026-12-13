//go:build integration

package redis

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"go.zerohttp.dev/zerohttp/v2/middleware/idempotency"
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

func TestIntegration_Store(t *testing.T) {
	s := New(integrationClient(t))
	ctx := context.Background()
	key := integrationKey("idempotency")

	record := idempotency.Record{
		StatusCode: 201,
		Headers:    []string{"Content-Type", "application/json"},
		Body:       []byte(`{"id":"order-1"}`),
		BodyHash:   "body-hash",
		CreatedAt:  time.Now(),
	}
	zhtest.AssertNoError(t, s.Set(ctx, key, record, time.Minute))

	got, found, err := s.Get(ctx, key)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, found)
	zhtest.AssertEqual(t, 201, got.StatusCode)
	zhtest.AssertEqual(t, `{"id":"order-1"}`, string(got.Body))
	zhtest.AssertEqual(t, "body-hash", got.BodyHash)

	token, locked, err := s.Lock(ctx, key)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, locked)
	zhtest.AssertNotEmpty(t, token)

	_, locked, err = s.Lock(ctx, key)
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, locked)

	zhtest.AssertNoError(t, s.Unlock(ctx, key, token))

	zhtest.AssertNoError(t, s.Delete(ctx, key))
	_, found, err = s.Get(ctx, key)
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, found)
}
