# zerohttp contrib examples

Runnable examples for the optional extensions and middleware adapters in [zerohttp contrib](../README.md).

All examples share one Go module, `go.zerohttp.dev/contrib/examples`. The module uses the leaf modules in this repository and the core `go.zerohttp.dev/zerohttp/v2` module.

## Prerequisites

The examples can build against published module versions. To build them against a local core checkout, run from the contrib repository root:

```bash
make workspace
```

This creates a local `go.work` that includes every module and the core checkout at `../zerohttp`.

## Directory structure

### `extensions/`

- [**`autocert/`**](extensions/autocert/) - Automatic TLS via Let's Encrypt
- [**`http3/`**](extensions/http3/) - HTTP/3 and QUIC support
- [**`http3_autocert/`**](extensions/http3_autocert/) - HTTP/3 with automatic TLS
- [**`websocket/`**](extensions/websocket/) - WebSocket support
- [**`webtransport/`**](extensions/webtransport/) - WebTransport protocol
- [**`webtransport_autocert/`**](extensions/webtransport_autocert/) - WebTransport with automatic TLS

### `middleware/`

- [**`cache/`**](middleware/cache/) - Redis-backed HTTP caching
- [**`compress/`**](middleware/compress/) - Brotli and Zstd compression
- [**`idempotency/`**](middleware/idempotency/) - Redis-backed idempotency
- [**`jwtauth/`**](middleware/jwtauth/) - JWT authentication with lestrrat-go/jwx
- [**`ratelimit/`**](middleware/ratelimit/) - Redis-backed rate limiting
- [**`tracer/`**](middleware/tracer/) - OpenTelemetry tracing

### `observability/`

- [**`prometheus/`**](observability/prometheus/) - Core Prometheus-compatible metrics and `/metrics`
- [**`otel/`**](observability/otel/) - OpenTelemetry observer, OTLP metrics, traces, and logs (no `/metrics`)
- [**`both/`**](observability/both/) - Prometheus `/metrics` through the OTel registry adapter plus OTLP traces and logs

### `sse/`

- [**`redis/`**](sse/redis/) - Redis-backed SSE broadcasting

## Running examples

From this directory:

```bash
go run ./extensions/websocket
```

For example:

```bash
cd examples
go run ./middleware/cache
```

## Common patterns

### Using an extension

```go
import (
    zh "go.zerohttp.dev/zerohttp/v2"
    zcws "go.zerohttp.dev/contrib/extensions/websocket/v2"
)

app := zh.New(zh.Config{
    Extensions: zh.ExtensionsConfig{
        WebSocketUpgrader: zcws.NewUpgrader(nil),
    },
})
```

### Using middleware with an external store

```go
import (
    "time"

    zh "go.zerohttp.dev/zerohttp/v2"
    zratelimit "go.zerohttp.dev/zerohttp/v2/middleware/ratelimit"
    redisratelimit "go.zerohttp.dev/contrib/middleware/ratelimit/redis/v2"
    "github.com/redis/go-redis/v9"
)

client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
store := redisratelimit.New(client, redisratelimit.Config{
    Algorithm: zratelimit.TokenBucket,
    Window:    time.Minute,
    Rate:      100,
})

app := zh.New()
app.Use(zratelimit.New(zratelimit.Config{
    Store:  store,
    Rate:   100,
    Window: time.Minute,
}))
```

See each example directory for complete, runnable code.
