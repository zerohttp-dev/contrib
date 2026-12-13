//go:build integration

package redis

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"go.zerohttp.dev/zerohttp/v2/middleware/ratelimit"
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

func TestIntegration_Store_AllAlgorithms(t *testing.T) {
	s := New(integrationClient(t))
	ctx := context.Background()

	for _, algorithm := range []ratelimit.Algorithm{
		ratelimit.TokenBucket,
		ratelimit.FixedWindow,
		ratelimit.SlidingWindow,
	} {
		t.Run(string(algorithm), func(t *testing.T) {
			key := integrationKey("ratelimit-" + string(algorithm))
			limit := ratelimit.Limit{
				Rate:      3,
				Window:    time.Minute,
				Algorithm: algorithm,
			}
			now := time.Now()

			for i := 4; i >= 1; i-- {
				result, err := s.CheckAndRecord(ctx, ratelimit.CheckRequest{
					Key:   key,
					Now:   now,
					Limit: limit,
				})
				zhtest.AssertNoError(t, err)
				if i > 1 {
					zhtest.AssertTrue(t, result.Allowed)
				} else {
					zhtest.AssertFalse(t, result.Allowed)
				}
			}
		})
	}
}
