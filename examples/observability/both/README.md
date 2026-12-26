# Prometheus and OpenTelemetry Example

This example wires OpenTelemetry traces, metrics, and logs into one zerohttp
server while also exposing Prometheus text metrics on `/metrics`:

- OTLP HTTP metric export with the HTTP semantic-convention observer
- OTLP HTTP trace export with the OpenTelemetry tracer adapter
- OTLP HTTP log export with trace-correlated JSON logs on stdout
- Registry adapter serves custom registry metrics on `/metrics` and exports them through the same OTel pipeline

## Prerequisites

Start an OTLP-compatible collector on `localhost:4318` (for example the OpenTelemetry Collector or Jaeger with OTLP enabled).

## Running the Example

```bash
go run .
```

The server starts on `http://localhost:8080`.

## Why the `Ignore` list?

The observer records HTTP RED metrics with the standard OpenTelemetry names
(`http.server.request.duration`, body sizes, and active requests). Without the
registry adapter's `Ignore` list, zerohttp's core metrics middleware would also
register its own Prometheus-style HTTP metric names (`http_requests_total`,
`http_request_duration_seconds`, `http_request_size_bytes`,
`http_response_size_bytes`, and `http_requests_in_flight`) in the same OTel
registry, and both naming schemes would be exported to OTLP.

`Ignore` makes those legacy names no-ops in the adapter, so HTTP traffic is
exported once using semantic conventions while custom application metrics such
as `orders_processed_total` still flow through the registry adapter to both
OTLP and `/metrics`. The example uses `zhmetrics.BuiltinHTTPMetricNames()`,
so it does not hardcode the legacy names.

## Endpoints

| Endpoint | Description |
|---|---|
| `GET /orders/{id}` | Records a custom counter, span, and correlated log |
| `GET /error` | Returns an error that is logged with trace fields |
| `GET /metrics` | Prometheus text exposition served by the registry adapter |

## Test Commands

```bash
curl http://localhost:8080/orders/42
curl http://localhost:8080/error
curl http://localhost:8080/metrics | grep orders_processed_total
```
