package main

import (
	"context"
	"log"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"
	redisratelimit "go.zerohttp.dev/contrib/middleware/ratelimit/redis/v2"
	zh "go.zerohttp.dev/zerohttp/v2"
	zratelimit "go.zerohttp.dev/zerohttp/v2/middleware/ratelimit"
)

func main() {
	// Create Redis client
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})

	// Test Redis connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		log.Fatalf("Failed to connect to Redis: %v\nMake sure Redis is running: docker run -d --name redis -p 6379:6379 redis:7-alpine", err)
	}

	// Create Redis-backed rate limit store using the contrib package. The
	// middleware passes its Limit to the store on every request.
	rate := 10
	window := time.Minute
	store := redisratelimit.New(client)

	// Configure the server with Redis store
	app := zh.New()
	app.Use(zratelimit.New(zratelimit.Config{
		Store:          store,
		Rate:           rate,
		Window:         window,
		Algorithm:      zratelimit.SlidingWindow,
		IncludeHeaders: new(true),
	}))

	app.GET("/", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		limit := w.Header().Get("RateLimit-Limit")
		remaining := w.Header().Get("RateLimit-Remaining")
		reset := w.Header().Get("RateLimit-Reset")

		return zh.Render.JSON(w, http.StatusOK, zh.M{
			"message":   "Hello with Redis rate limiting!",
			"limit":     limit,
			"remaining": remaining,
			"reset":     reset,
		})
	}))

	log.Fatal(app.Start(context.Background()))
}
