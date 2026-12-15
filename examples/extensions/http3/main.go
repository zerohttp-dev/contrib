package main

import (
	"context"
	"log"
	"net/http"

	"go.zerohttp.dev/contrib/extensions/http3/v2"
	zh "go.zerohttp.dev/zerohttp/v2"
	"go.zerohttp.dev/zerohttp/v2/httpx"
)

func main() {
	log.Fatal(newApp().Start(context.Background()))
}

func newApp() *zh.Server {
	certFile, keyFile := "localhost+2.pem", "localhost+2-key.pem"

	// Create the HTTP/3 server before the app so it can be injected through
	// Config. Its handler is set once the app exists.
	h3Server := http3.New(":8443", nil)

	app := zh.New(
		zh.Config{
			TLS: zh.TLSConfig{
				Addr:     ":8443",
				CertFile: certFile,
				KeyFile:  keyFile,
			},
			Extensions: zh.ExtensionsConfig{HTTP3Server: h3Server},
		},
	)
	h3Server.Handler = app

	app.GET("/", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		w.Header().Set(httpx.HeaderContentType, httpx.MIMETextPlain)
		_, err := w.Write([]byte("Hello over HTTP/3!\n"))
		return err
	}))

	// Start serves HTTPS and HTTP/3 together.
	return app
}
