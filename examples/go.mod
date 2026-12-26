module go.zerohttp.dev/contrib/examples

go 1.27.0

require (
	github.com/alicebob/miniredis/v2 v2.41.0
	github.com/andybalholm/brotli v1.3.0
	github.com/gorilla/websocket v1.5.3
	github.com/klauspost/compress v1.21.0
	github.com/lestrrat-go/jwx/v3 v3.5.1
	github.com/quic-go/quic-go v0.66.0
	github.com/quic-go/webtransport-go v0.14.0
	github.com/redis/go-redis/v9 v9.24.1
	go.opentelemetry.io/otel v1.48.0
	go.opentelemetry.io/otel/sdk v1.48.0
	go.opentelemetry.io/otel/sdk/metric v1.48.0
	go.zerohttp.dev/contrib/extensions/autocert/v2 v2.0.0
	go.zerohttp.dev/contrib/extensions/http3/v2 v2.0.0
	go.zerohttp.dev/contrib/extensions/websocket/v2 v2.0.0
	go.zerohttp.dev/contrib/extensions/webtransport/v2 v2.0.0
	go.zerohttp.dev/contrib/log/otel/otlp/v2 v2.0.0
	go.zerohttp.dev/contrib/metrics/otel/otlp/v2 v2.0.0
	go.zerohttp.dev/contrib/metrics/otel/registry/v2 v2.0.0
	go.zerohttp.dev/contrib/metrics/otel/v2 v2.0.0
	go.zerohttp.dev/contrib/middleware/cache/redis/v2 v2.0.0
	go.zerohttp.dev/contrib/middleware/compress/brotli/v2 v2.0.0
	go.zerohttp.dev/contrib/middleware/compress/zstd/v2 v2.0.0
	go.zerohttp.dev/contrib/middleware/idempotency/redis/v2 v2.0.0
	go.zerohttp.dev/contrib/middleware/jwtauth/jwx/v2 v2.0.0
	go.zerohttp.dev/contrib/middleware/ratelimit/redis/v2 v2.0.0
	go.zerohttp.dev/contrib/middleware/tracer/otel/otlp/v2 v2.0.0
	go.zerohttp.dev/contrib/middleware/tracer/otel/v2 v2.0.0
	go.zerohttp.dev/contrib/sse/redis/v2 v2.0.0
	go.zerohttp.dev/contrib/storage/redis/v2 v2.0.0
	go.zerohttp.dev/zerohttp/v2 v2.10.0
	golang.org/x/crypto v0.62.0
)

require (
	github.com/cenkalti/backoff/v7 v7.0.3 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/decred/dcrd/dcrec/secp256k1/v4 v4.4.1 // indirect
	github.com/dunglas/httpsfv v1.1.2 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/goccy/go-json v0.12.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.34.0 // indirect
	github.com/lestrrat-go/blackmagic v1.0.4 // indirect
	github.com/lestrrat-go/dsig v1.5.0 // indirect
	github.com/lestrrat-go/dsig-secp256k1 v1.0.0 // indirect
	github.com/lestrrat-go/httpcc v1.0.1 // indirect
	github.com/lestrrat-go/httprc/v3 v3.0.6 // indirect
	github.com/lestrrat-go/option/v2 v2.0.0 // indirect
	github.com/quic-go/qpack v0.6.0 // indirect
	github.com/segmentio/asm v1.2.1 // indirect
	github.com/valyala/fastjson v1.6.10 // indirect
	github.com/yuin/gopher-lua v1.1.2 // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/contrib/bridges/otelslog v0.21.1 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc v0.24.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp v0.24.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp v1.48.0 // indirect
	go.opentelemetry.io/otel/log v1.48.0 // indirect
	go.opentelemetry.io/otel/metric v1.48.0 // indirect
	go.opentelemetry.io/otel/sdk/log v1.48.0 // indirect
	go.opentelemetry.io/otel/trace v1.48.0 // indirect
	go.opentelemetry.io/proto/otlp v1.12.0 // indirect
	go.opentelemetry.io/proto/slim/otlp v1.11.1 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261208174415-ec42e8b014cb // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261208174415-ec42e8b014cb // indirect
	google.golang.org/grpc v1.85.1 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace (
	go.zerohttp.dev/contrib/log/otel/otlp/v2 => ../log/otel/otlp
	go.zerohttp.dev/contrib/metrics/otel/otlp/v2 => ../metrics/otel/otlp
	go.zerohttp.dev/contrib/metrics/otel/registry/v2 => ../metrics/otel/registry
	go.zerohttp.dev/contrib/metrics/otel/v2 => ../metrics/otel
	go.zerohttp.dev/contrib/middleware/tracer/otel/otlp/v2 => ../middleware/tracer/otel/otlp
	go.zerohttp.dev/contrib/middleware/tracer/otel/v2 => ../middleware/tracer/otel
)
