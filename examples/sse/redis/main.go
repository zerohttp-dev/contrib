package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
	redissse "go.zerohttp.dev/contrib/sse/redis/v2"
	zh "go.zerohttp.dev/zerohttp/v2"
	"go.zerohttp.dev/zerohttp/v2/metrics"
	"go.zerohttp.dev/zerohttp/v2/sse"
)

func main() {
	client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	defer func() { _ = client.Close() }()

	app, cleanup := newApp(client)
	defer cleanup()
	log.Fatal(app.Start(context.Background()))
}

func newApp(client *redis.Client) (*zh.Server, func()) {
	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = ":8080"
	}

	// The broadcaster is built before the app, so create the registry first and
	// hand the same one to both through metrics.Config.Registry.
	registry := metrics.NewRegistry()
	broadcaster := redissse.New(client, redissse.Config{
		ChannelPrefix: "example:sse:",
		Metrics:       registry,
	})
	cleanup := func() { _ = broadcaster.Close() }

	// Topic tags entries so several topic-scoped replayers can share one stream.
	replayer := redissse.NewReplayer(client, redissse.ReplayerConfig{
		StreamKey: "example:sse:events",
		Topic:     "news",
		Metrics:   registry,
	})

	// WriteTimeout must stay zero for long-lived SSE connections.
	server := &http.Server{
		Addr:         addr,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 0,
		IdleTimeout:  120 * time.Second,
	}

	app := zh.New(zh.Config{
		HTTP: zh.HTTPConfig{Server: server},
		Metrics: metrics.Config{
			Enabled:  new(true),
			Registry: registry,
		},
	})

	app.GET("/events/all", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		stream, err := sse.New(w, r)
		if err != nil {
			return err
		}
		defer func() { _ = stream.Close() }()

		broadcaster.Register(r.Context(), stream)
		defer broadcaster.Unregister(r.Context(), stream)

		_ = stream.Send(sse.Event{Name: "info", Data: []byte("connected to broadcast")})
		<-r.Context().Done()
		return nil
	}))

	app.GET("/events", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		// WithReplay registers and subscribes, then replays events after
		// Last-Event-ID while holding live delivery so nothing is missed.
		stream, err := broadcaster.WithReplay(w, r, replayer, "news")
		if err != nil {
			return err
		}
		defer func() { _ = stream.Close() }()
		defer broadcaster.Unregister(r.Context(), stream)
		defer broadcaster.Unsubscribe(r.Context(), stream, "news")

		_ = stream.Send(sse.Event{Name: "info", Data: []byte("subscribed to news")})
		<-r.Context().Done()
		return nil
	}))

	app.POST("/publish", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		msg := r.URL.Query().Get("msg")
		if msg == "" {
			msg = "hello on " + addr
		}

		event := replayer.Store(sse.Event{
			Name: "news",
			Data: []byte(msg),
		})
		broadcaster.BroadcastTo(r.Context(), "news", event)

		_, err := fmt.Fprintf(w, "sent to %d local subscribers\n", broadcaster.TopicCount("news"))
		return err
	}))

	app.POST("/broadcast", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		msg := r.URL.Query().Get("msg")
		if msg == "" {
			msg = "broadcast from " + addr
		}

		broadcaster.Broadcast(r.Context(), sse.Event{
			Name: "broadcast",
			Data: []byte(msg),
		})

		_, err := fmt.Fprintf(w, "sent to %d local connections\n", broadcaster.ConnectionCount())
		return err
	}))

	return app, cleanup
}
