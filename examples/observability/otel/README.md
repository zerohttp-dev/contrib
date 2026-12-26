# OpenTelemetry Example

This example exports metrics, traces, and logs over OTLP without a Prometheus
registry:

- `metrics/otel` observer records standard HTTP semantic-convention RED metrics
- OTLP HTTP metric export with request and response body size and active request instruments
- OTLP HTTP trace export with the OpenTelemetry tracer adapter
- OTLP HTTP log export with trace-correlated JSON logs on stdout

The server runs in observer-only mode: `Metrics.Registry` is nil, so zerohttp
does not create a default registry, metrics server, or `/metrics` endpoint, and
the legacy `http_requests_total` family is not recorded.

## Prerequisites

Start an OTLP-compatible collector on `localhost:4318` (for example the OpenTelemetry Collector or Jaeger with OTLP enabled).

## Running the Example

```bash
go run .
```

The server starts on `http://localhost:8080`.

## Endpoints

| Endpoint | Description |
|---|---|
| `GET /orders/{id}` | Records a span, semconv metrics, and a correlated log |
| `GET /error` | Returns an error that is logged with trace fields |

## Test Commands

```bash
curl http://localhost:8080/orders/42
curl http://localhost:8080/error
```

The OpenTelemetry service name is `zerohttp-otel-example`.
