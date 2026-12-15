package main

import (
	"context"
	"flag"
	"log"
	"net/http"

	zcautocert "go.zerohttp.dev/contrib/extensions/autocert/v2"
	"go.zerohttp.dev/contrib/extensions/http3/v2"
	zh "go.zerohttp.dev/zerohttp/v2"
	"go.zerohttp.dev/zerohttp/v2/httpx"
	"golang.org/x/crypto/acme/autocert"
)

func main() {
	domain := flag.String("domain", "", "Domain name for Let's Encrypt certificate (required)")
	flag.Parse()

	if *domain == "" {
		log.Fatal("Please provide a domain name with -domain flag")
	}

	log.Fatal(newApp(*domain).Start(context.Background()))
}

func newApp(domain string) *zh.Server {
	// Create autocert manager for automatic certificates
	mgr := zcautocert.New(
		autocert.DirCache("/var/cache/certs"),
		[]string{domain},
	)

	// Create the HTTP/3 server before the app so it can be injected through
	// Config. Its handler is set once the app exists.
	h3Server := http3.NewWithAutocert(":443", nil, mgr)

	// Create zerohttp server with autocert manager
	app := zh.New(
		zh.Config{
			HTTP: zh.HTTPConfig{
				Addr: ":80",
			},
			TLS: zh.TLSConfig{
				Addr: ":443",
			},
			Extensions: zh.ExtensionsConfig{
				AutocertManager: mgr,
				HTTP3Server:     h3Server,
			},
		},
	)
	h3Server.Handler = app

	// Add routes
	app.GET("/", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		w.Header().Set(httpx.HeaderContentType, httpx.MIMETextPlain)
		_, err := w.Write([]byte("Hello over HTTP/3!\n"))
		return err
	}))

	// Start with AutoTLS (HTTP, HTTPS, and HTTP/3)
	// This starts:
	// - HTTP server on :80 (for ACME challenges and redirects)
	// - HTTPS server on :443 (HTTP/1 and HTTP/2 with AutoTLS)
	// - HTTP/3 server on :443
	return app
}
