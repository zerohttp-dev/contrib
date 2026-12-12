package main

import (
	"fmt"
	"log"
	"net/http"

	"github.com/gorilla/websocket"
	zcws "go.zerohttp.dev/contrib/extensions/websocket/v2"
	zh "go.zerohttp.dev/zerohttp/v2"
)

func main() {
	gupgrader := &websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool {
			return true // Allow all origins for demo
		},
	}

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

		clientAddr := ws.RemoteAddr().String()
		log.Printf("WebSocket client connected: %s", clientAddr)

		for {
			mt, msg, err := ws.ReadMessage(r.Context())
			if err != nil {
				log.Printf("WebSocket client disconnected: %s (%v)", clientAddr, err)
				break
			}

			log.Printf("Received from %s: %s", clientAddr, string(msg))

			response := fmt.Appendf(nil, "Echo: %s", msg)
			if err := ws.WriteMessage(r.Context(), mt, response); err != nil {
				log.Printf("Write error: %v", err)
				break
			}
		}

		return nil
	}))

	log.Fatal(app.ListenAndServe())
}
