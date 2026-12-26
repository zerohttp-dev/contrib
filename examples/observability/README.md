# Observability Examples

Three runnable configurations for zerohttp metrics and OpenTelemetry:

| Example | Metrics pipeline | OTLP traces and logs | `/metrics` |
|---|---|---|---|
| [`prometheus`](prometheus/) | Core Prometheus-compatible registry | No | Yes, core handler |
| [`otel`](otel/) | OpenTelemetry observer only, OTLP export | Yes | No |
| [`both`](both/) | OpenTelemetry observer plus registry adapter | Yes | Yes, adapter handler |

Run one from the contrib `examples` directory:

```bash
go run ./observability/prometheus
go run ./observability/otel
go run ./observability/both
```

The `otel` and `both` examples expect an OTLP-compatible collector on
`localhost:4318`.
