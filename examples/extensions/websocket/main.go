package main

import (
	"context"
	"fmt"
	"log"
	"net/http"

	"github.com/gorilla/websocket"
	zcws "go.zerohttp.dev/contrib/extensions/websocket/v2"
	zh "go.zerohttp.dev/zerohttp/v2"
)

func main() {
	log.Fatal(newApp().Start(context.Background()))
}

func newApp() *zh.Server {
	// CheckOrigin is left nil. gorilla/websocket then accepts same-origin
	// requests only; do not override it to allow every origin unless the
	// handler authenticates the connection independently.
	gupgrader := &websocket.Upgrader{}

	// Create zerohttp server with WebSocket support
	// Disable built-in middlewares to avoid CSP blocking inline styles/scripts in the demo
	app := zh.New(
		zh.Config{
			DisableBuiltinMiddlewares: true,
			Extensions: zh.ExtensionsConfig{
				WebSocketUpgrader: zcws.NewUpgrader(gupgrader),
			},
		},
	)

	app.GET("/", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		return zh.Render.File(w, r, "static/index.html")
	}))

	app.GET("/ws", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		upgrader := app.WebSocketUpgrader()
		if upgrader == nil {
			return fmt.Errorf("websocket upgrader not configured")
		}

		ws, err := upgrader.Upgrade(w, r)
		if err != nil {
			return err
		}
		defer func() {
			if err := ws.Close(); err != nil {
				log.Printf("WebSocket close error: %v", err)
			}
		}()

		// The adapter caps a message at DefaultReadLimit (1 MiB). Call
		// SetReadLimit to change it for larger or smaller payloads.
		ws.SetReadLimit(1 << 20)

		clientAddr := ws.RemoteAddr().String()
		log.Printf("WebSocket client connected: %s", clientAddr) //nolint:gosec // example logs its own client address

		for {
			mt, msg, err := ws.ReadMessage(r.Context())
			if err != nil {
				log.Printf("WebSocket client disconnected: %s (%v)", clientAddr, err) //nolint:gosec // example logs its own client address
				break
			}

			log.Printf("Received from %s: %s", clientAddr, string(msg)) //nolint:gosec // example echoes the client message

			response := fmt.Appendf(nil, "Echo: %s", msg)
			if err := ws.WriteMessage(r.Context(), mt, response); err != nil {
				log.Printf("Write error: %v", err)
				break
			}
		}

		return nil
	}))

	return app
}
