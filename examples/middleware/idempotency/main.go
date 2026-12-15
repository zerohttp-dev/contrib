package main

import (
	"context"
	"log"
	"net/http"

	"github.com/redis/go-redis/v9"
	redisidempotency "go.zerohttp.dev/contrib/middleware/idempotency/redis/v2"
	zh "go.zerohttp.dev/zerohttp/v2"
	zidempotency "go.zerohttp.dev/zerohttp/v2/middleware/idempotency"
)

func main() {
	// Create Redis client
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})

	log.Fatal(newApp(client).Start(context.Background()))
}

func newApp(client *redis.Client) *zh.Server {
	// Create Redis-backed idempotency store
	store := redisidempotency.New(client, redisidempotency.Config{
		KeyPrefix: "idempotency",
	})

	app := zh.New()

	// Use idempotency middleware with Redis store
	app.Use(zidempotency.New(zidempotency.Config{
		Store: store,
	}))

	app.POST("/payments", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		// Process payment...
		log.Println("Processing payment...")
		return zh.Render.JSON(w, http.StatusCreated, zh.M{
			"status":  "success",
			"message": "Payment processed",
		})
	}))

	return app
}
