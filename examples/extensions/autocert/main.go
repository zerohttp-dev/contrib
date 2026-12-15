package main

import (
	"context"
	"log"
	"net/http"

	zcautocert "go.zerohttp.dev/contrib/extensions/autocert/v2"
	zh "go.zerohttp.dev/zerohttp/v2"
	"golang.org/x/crypto/acme/autocert"
)

var hosts = []string{
	"example.com",     // Your domain
	"www.example.com", // Additional domains
}

func main() {
	log.Fatal(newApp().Start(context.Background()))
}

func newApp() *zh.Server {
	// Create autocert manager for automatic Let's Encrypt certificates
	mgr := zcautocert.New(
		autocert.DirCache("/var/cache/certs"), // Certificate cache directory
		hosts,
	)

	app := zh.New(
		zh.Config{
			HTTP: zh.HTTPConfig{
				Addr: ":80", // HTTP port for ACME challenges
			},
			TLS: zh.TLSConfig{
				Addr: ":443", // HTTPS port
			},
			Extensions: zh.ExtensionsConfig{
				AutocertManager: mgr, // Enable auto TLS
			},
		},
	)

	app.GET("/", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		return zh.Render.JSON(w, 200, zh.M{
			"message": "Hello, Auto TLS World!",
			"tls":     r.TLS != nil,
			"host":    r.Host,
		})
	}))

	// Start serves HTTP (for ACME challenges + redirects), HTTPS, and HTTP/3
	// automatically when it detects the autocert manager.
	return app
}
