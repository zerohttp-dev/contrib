# Prometheus Metrics Example

This example uses only zerohttp's built-in Prometheus-compatible metrics:

- Core metrics middleware records HTTP request count, duration, and body sizes
- Custom application counter `orders_processed_total`
- `/metrics` served on the main server using the Prometheus text format

## Running the Example

```bash
go run .
```

The server starts on `http://localhost:8080` and serves metrics at
`http://localhost:8080/metrics`.

## Endpoints

| Endpoint | Description |
|---|---|
| `GET /orders/{id}` | Records a custom counter and returns an order |
| `GET /error` | Returned errors are recorded with status 500 |
| `GET /metrics` | Prometheus text exposition |

## Test Commands

```bash
curl http://localhost:8080/orders/42
curl http://localhost:8080/error
curl http://localhost:8080/metrics | grep -E 'http_requests_total|orders_processed_total'
```

No OpenTelemetry modules are imported. For a fuller tour of the core metrics
package, including the dedicated metrics server, see the core
[`examples/metrics`](https://github.com/zerohttp-dev/zerohttp/tree/master/examples/metrics).
