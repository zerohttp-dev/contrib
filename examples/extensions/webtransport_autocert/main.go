package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
	zcautocert "go.zerohttp.dev/contrib/extensions/autocert/v2"
	zcwt "go.zerohttp.dev/contrib/extensions/webtransport/v2"
	zh "go.zerohttp.dev/zerohttp/v2"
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
	// Create autocert manager for Let's Encrypt
	mgr := zcautocert.New(
		autocert.DirCache("/var/cache/certs"),
		[]string{domain},
	)

	// Create HTTP/3 server. Its handler is set once the app exists.
	h3 := &http3.Server{
		Addr: ":443",
	}

	// Create WebTransport server
	wtServer := zcwt.New(h3)
	webtransport.ConfigureHTTP3Server(h3)

	// Create zerohttp app with autocert manager
	app := zh.New(
		zh.Config{
			HTTP: zh.HTTPConfig{
				Addr: ":80", // HTTP port for ACME challenges
			},
			DisableBuiltinMiddlewares: true,
			TLS: zh.TLSConfig{
				Addr: ":443", // HTTPS port
			},
			Extensions: zh.ExtensionsConfig{
				AutocertManager:    mgr,
				WebTransportServer: wtServer,
			},
		},
	)
	h3.Handler = app

	// Serve the HTML client
	app.GET("/", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		w.Header().Add("Alt-Svc", `h3=":443"; ma=86400`)
		return zh.Render.File(w, r, "static/index.html")
	}))

	// WebTransport endpoint - register CONNECT handler
	app.CONNECT("/wt", zh.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		sess, err := wtServer.Upgrade(w, r)
		if err != nil {
			return err
		}
		go handleSession(sess)
		return nil
	}))

	// Start with AutoTLS - WebTransport starts automatically with Let's Encrypt!
	return app
}

func handleSession(sess *webtransport.Session) {
	defer func() {
		if err := sess.CloseWithError(0, "done"); err != nil {
			log.Printf("Error closing session: %v", err)
		}
	}()

	log.Printf("WebTransport session from %s", sess.RemoteAddr())

	// Handle datagrams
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

	// Handle streams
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
