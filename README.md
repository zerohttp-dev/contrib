# zerohttp contrib

[![CI](https://github.com/zerohttp-dev/contrib/actions/workflows/test.yaml/badge.svg)](https://github.com/zerohttp-dev/contrib/actions/workflows/test.yaml)
[![Coverage Status](https://coveralls.io/repos/github/zerohttp-dev/contrib/badge.svg?branch=master)](https://coveralls.io/github/zerohttp-dev/contrib?branch=master)

Optional extensions and middleware adapters for [zerohttp](https://github.com/zerohttp-dev/zerohttp). Each leaf is a standalone Go module, so you import only what you need.

Documentation lives at [zerohttp-dev.github.io/contrib](https://zerohttp-dev.github.io/contrib/), and will move to [zerohttp.dev](https://zerohttp.dev) when the site is deployed. The configuration loader moved to the separate [`zerohttp-dev/config`](https://github.com/zerohttp-dev/config) repository as `go.zerohttp.dev/config/v2`.

## Installation

```bash
go get go.zerohttp.dev/contrib/<module-path>/v2
```

For example:

```bash
go get go.zerohttp.dev/contrib/extensions/websocket/v2
go get go.zerohttp.dev/contrib/middleware/cache/redis/v2
go get go.zerohttp.dev/contrib/metrics/otel/v2
go get go.zerohttp.dev/contrib/log/otel/otlp/v2
go get go.zerohttp.dev/contrib/observability/otel/v2
```

## Extensions

| Extension | Description | Example |
|---|---|---|
| `extensions/autocert` | Automatic TLS via [Let's Encrypt](https://letsencrypt.org/) | [examples/extensions/autocert](examples/extensions/autocert) |
| `extensions/http3` | HTTP/3 support via [quic-go/quic-go](https://github.com/quic-go/quic-go) | [examples/extensions/http3](examples/extensions/http3) |
| `extensions/webtransport` | WebTransport support via [quic-go/webtransport-go](https://github.com/quic-go/webtransport-go) | [examples/extensions/webtransport](examples/extensions/webtransport) |
| `extensions/websocket` | WebSocket support via [gorilla/websocket](https://github.com/gorilla/websocket) | [examples/extensions/websocket](examples/extensions/websocket) |

## Middleware

| Middleware | Description | Example |
|---|---|---|
| `middleware/cache/redis` | Redis store for response caching | [examples/middleware/cache](examples/middleware/cache) |
| `middleware/compress/brotli` | Brotli codec | [examples/middleware/compress](examples/middleware/compress) |
| `middleware/compress/zstd` | Zstd codec | [examples/middleware/compress](examples/middleware/compress) |
| `middleware/idempotency/redis` | Redis store for idempotency | [examples/middleware/idempotency](examples/middleware/idempotency) |
| `middleware/jwtauth/jwx` | JWT support via [lestrrat-go/jwx](https://github.com/lestrrat-go/jwx) | [examples/middleware/jwtauth](examples/middleware/jwtauth) |
| `middleware/ratelimit/redis` | Redis store for distributed limits | [examples/middleware/ratelimit](examples/middleware/ratelimit) |
| `middleware/tracer/otel` | OpenTelemetry tracer adapter, API only | [examples/middleware/tracer](examples/middleware/tracer) |
| `middleware/tracer/otel/otlp` | OTLP HTTP and gRPC setup helpers | [examples/middleware/tracer](examples/middleware/tracer) |

## Metrics

| Module | Description | Example |
|---|---|---|
| `metrics/otel` | OpenTelemetry HTTP server observer and standalone middleware using stable HTTP semantic conventions | [examples/observability/otel](examples/observability/otel) |
| `metrics/otel/registry` | OpenTelemetry implementation of `metrics.Registry` with context, exemplars, collectors, and `Gather` | [examples/observability/both](examples/observability/both) |
| `metrics/otel/otlp` | MeterProvider setup with OTLP HTTP and gRPC metric exporters | [examples/observability/otel](examples/observability/otel) |

## Logging

| Module | Description | Example |
|---|---|---|
| `log/otel/otlp` | OTLP HTTP and gRPC `slog.Handler` with minimum level filtering and trace context bridging | [examples/observability/otel](examples/observability/otel) |

## Observability

| Module | Description | Example |
|---|---|---|
| `observability/otel` | One-call setup for OTLP logs, traces, metrics, the HTTP observer, and metrics registry adapter | [starter](https://github.com/zerohttp-dev/starter) |

## SSE

| Module | Description | Example |
|---|---|---|
| `sse/redis` | Redis Pub/Sub broadcaster and Streams replayer for SSE | [examples/sse/redis](examples/sse/redis) |

## Storage

| Storage | Description | Example |
|---|---|---|
| `storage/redis` | Redis adapter implementing `storage.Storage`, `storage.Claimer`, `storage.Locker`, and `storage.Inspector` | [examples/storage/redis](examples/storage/redis) |

## Structure

```text
extensions/   # Protocol extensions (HTTP/3, WebTransport, WebSocket, autocert)
middleware/   # Middleware adapters backed by external services
metrics/      # OpenTelemetry metrics observer, registry adapter, and OTLP setup
log/          # Trace-correlated logging and OTLP log export
observability/ # Combined OpenTelemetry logs, traces, and metrics setup
sse/          # SSE broadcast backends
storage/      # Storage adapters
examples/     # One module with runnable examples
```

Every leaf directory under `extensions/`, `middleware/`, `metrics/`, `log/`, `observability/`, `sse/`, and `storage/` is an independent Go module. `examples/` is a single module containing runnable examples. Each library module path ends in `/v2` and the module is tagged independently, for example `middleware/cache/redis/v2.0.0`.

Redis-backed modules default to constant `zerohttp:<module>:` key and channel namespaces. Applications that share a Redis database must set each store's prefix (`KeyPrefix`) and, for `sse/redis`, both `ChannelPrefix` and `StreamKey`; otherwise their cache entries, idempotency records, rate-limit buckets, Pub/Sub messages, and stream entries collide. See each module's package documentation for details.

## Development

Go 1.27 or newer is required. To build all modules against a local core checkout, clone both repositories side by side:

```bash
git clone https://github.com/zerohttp-dev/zerohttp.git
git clone https://github.com/zerohttp-dev/contrib.git
```

Then create a workspace and run the tests:

```bash
cd contrib
make workspace
make test
```

`make workspace` writes a local `go.work` that includes every module and the core checkout at `../zerohttp`, overriding published module versions for local development. Set `ZEROHTTP_DIR` to use a different core location. The workspace file is generated and is not committed. Without a workspace, modules build against their published dependency versions.

Run an example with:

```bash
cd examples
go run ./extensions/websocket
```

## Releases

Modules are versioned independently with tags in the form `<module>/v2.0.0`, for example `middleware/cache/redis/v2.0.0`. Pushing a tag runs that module's tests and creates a GitHub release. Tags are signed locally:

```bash
git tag -s middleware/cache/redis/v2.0.0 -m "middleware/cache/redis v2.0.0"
git push origin middleware/cache/redis/v2.0.0
```

GitHub emits no push events when more than three tags arrive in a single push, so push at most three tags at a time.

## Reference implementations

The modules in this repository demonstrate how to integrate specific third-party libraries with zerohttp.

If you need a different library or backend, create your own module. Copy the adapter code, modify it for your library, and maintain it in your own project or as a separate module.

The zerohttp core is intentionally minimal with zero dependencies. This repository provides optional integrations that you can adopt or replace.

## License

MIT License, see [LICENSE](LICENSE) for details.
