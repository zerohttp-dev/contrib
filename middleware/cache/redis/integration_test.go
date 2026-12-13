//go:build integration

package redis

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"go.zerohttp.dev/zerohttp/v2/middleware/cache"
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
	key := integrationKey("cache")

	record := cache.Record{
		StatusCode:   200,
		Headers:      map[string][]string{"Content-Type": {"text/plain"}},
		Body:         []byte("cached body"),
		ETag:         "etag-1",
		LastModified: time.Now(),
		StoredAt:     time.Now(),
	}
	zhtest.AssertNoError(t, s.Set(ctx, key, record, time.Minute))

	got, found, err := s.Get(ctx, key)
	zhtest.AssertNoError(t, err)
	zhtest.AssertTrue(t, found)
	zhtest.AssertEqual(t, 200, got.StatusCode)
	zhtest.AssertEqual(t, "cached body", string(got.Body))
	zhtest.AssertEqual(t, "etag-1", got.ETag)

	zhtest.AssertNoError(t, s.Delete(ctx, key))
	_, found, err = s.Get(ctx, key)
	zhtest.AssertNoError(t, err)
	zhtest.AssertFalse(t, found)
}
