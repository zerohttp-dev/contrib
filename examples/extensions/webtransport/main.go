package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
	zcwt "go.zerohttp.dev/contrib/extensions/webtransport/v2"
	zh "go.zerohttp.dev/zerohttp/v2"
	"go.zerohttp.dev/zerohttp/v2/httpx"
)

func main() {
	log.Fatal(newApp().Start(context.Background()))
}

func newApp() *zh.Server {
	certFile, keyFile := "localhost+2.pem", "localhost+2-key.pem"

	// Create HTTP/3 server for WebTransport. Its handler is set once the app
	// exists.
	h3 := &http3.Server{
		Addr: ":8443",
		TLSConfig: &tls.Config{
			NextProtos: []string{"h3"},
		},
	}

	// Create WebTransport server. The same instance must be handed to zerohttp
	// and used for Upgrade: webtransport-go keeps the QUIC connection to
	// session-manager mapping per server instance.
	// CheckOrigin is left unset, so webtransport-go accepts same-origin
	// requests only. Do not allow every origin unless the CONNECT handler
	// authenticates the request independently.
	wtServer := zcwt.New(h3)

	// Configure HTTP/3 server for WebTransport
	webtransport.ConfigureHTTP3Server(h3)

	app := zh.New(
		zh.Config{
			HTTP:                      zh.HTTPConfig{Enabled: new(false)},
			DisableBuiltinMiddlewares: true,
			TLS: zh.TLSConfig{
				Addr:     ":8443",
				CertFile: certFile,
				KeyFile:  keyFile,
			},
			Extensions: zh.ExtensionsConfig{
				WebTransportServer: wtServer,
			},
		},
	)
	h3.Handler = app

	app.GET("/", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		w.Header().Add(httpx.HeaderAltSvc, `h3=":8443"; ma=86400`)
		return zh.Render.File(w, r, "static/index.html")
	}))

	app.CONNECT("/wt", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		sess, err := wtServer.Upgrade(w, r)
		if err != nil {
			return err
		}
		go handleSession(sess)
		return nil
	}))

	return app
}

func handleSession(sess *webtransport.Session) {
	defer func() {
		if err := sess.CloseWithError(0, "done"); err != nil {
			log.Printf("Error closing session: %v", err)
		}
	}()

	log.Printf("WebTransport session from %s", sess.RemoteAddr())

	go func() {
		for {
			msg, err := sess.ReceiveDatagram(context.Background())
			if err != nil {
				return
			}
			if err := sess.SendDatagram(append([]byte("Echo: "), msg...)); err != nil {
				log.Printf("Error sending datagram: %v", err)
				return
			}
		}
	}()

	for {
		stream, err := sess.AcceptStream(context.Background())
		if err != nil {
			return
		}
		go func(str *webtransport.Stream) {
			defer func() {
				if err := str.Close(); err != nil {
					log.Printf("Error closing stream: %v", err)
				}
			}()
			buf := make([]byte, 1024)
			for {
				n, err := str.Read(buf)
				if n > 0 {
					msg := string(buf[:n])
					response := fmt.Sprintf("[%s] Echo: %s", time.Now().Format("15:04:05"), msg)
					if _, err := str.Write([]byte(response)); err != nil {
						log.Printf("Error writing to stream: %v", err)
						return
					}
				}
				if err != nil {
					return
				}
			}
		}(stream)
	}
}
