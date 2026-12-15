package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"
	zstorage "go.zerohttp.dev/contrib/storage/redis/v2"
	zh "go.zerohttp.dev/zerohttp/v2"
	zidempotency "go.zerohttp.dev/zerohttp/v2/middleware/idempotency"
)

func main() {
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		log.Fatalf("Failed to connect to Redis: %v\nMake sure Redis is running: docker run -d --name redis -p 6379:6379 redis:7-alpine", err)
	}
	defer func() { _ = client.Close() }()

	app, err := newApp(client)
	if err != nil {
		log.Fatal(err)
	}
	log.Fatal(app.Start(context.Background()))
}

func newApp(client *redis.Client) (*zh.Server, error) {
	// Storage is the generic Redis-backed key-value layer. It also implements
	// storage.Claimer, storage.Locker, and storage.Inspector, so middleware
	// adapters can build on it.
	store := zstorage.New(client, zstorage.Config{
		KeyPrefix: "example:storage",
		LockTTL:   30 * time.Second,
	})

	// The idempotency middleware needs a RecordStore and a Locker. The adapter
	// maps those onto the storage's key-value and lock methods.
	idempotencyStore, err := zidempotency.NewStorageAdapter(store)
	if err != nil {
		return nil, fmt.Errorf("failed to create idempotency adapter: %w", err)
	}

	app := zh.New()
	app.Use(zidempotency.New(zidempotency.Config{
		Store: idempotencyStore,
	}))

	app.POST("/orders", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		log.Println("Creating order...")
		return zh.Render.JSON(w, http.StatusCreated, zh.M{
			"id":     "order-1",
			"status": "created",
		})
	}))

	return app, nil
}
