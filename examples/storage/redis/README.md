# Redis Storage Example

This example demonstrates the Redis storage adapter from
`go.zerohttp.dev/contrib/storage/redis/v2`. The adapter implements
`storage.Storage`, `storage.Claimer`, `storage.Locker`, and
`storage.Inspector`, and the example wires it into the idempotency middleware
through `idempotency.NewStorageAdapter`.

## Running the Example

Start Redis, then run the example:

```bash
docker run -d --name redis -p 6379:6379 redis:7-alpine
go run .
```

The server starts on `http://localhost:8080`.

## Test Commands

Send the same idempotent request twice:

```bash
curl -i -X POST \
  -H "Idempotency-Key: demo-1" \
  -H "Content-Type: application/json" \
  -d '{"item":"book"}' \
  http://localhost:8080/orders
```

The first response is stored in Redis. The second response is replayed and
carries `X-Idempotency-Replay: true`; the handler runs only once.

```bash
curl -i -X POST \
  -H "Idempotency-Key: demo-1" \
  -H "Content-Type: application/json" \
  -d '{"item":"book"}' \
  http://localhost:8080/orders
```

Send the same key with a different body to see the 422 response.

## Using the Storage Directly

```go
store := storage.New(client, storage.Config{KeyPrefix: "myapp"})

if err := store.Set(ctx, "key", []byte("value"), time.Hour); err != nil {
    return err
}
value, found, err := store.Get(ctx, "key")

claimed, err := store.Claim(ctx, "job:1", []byte("worker-a"), time.Minute)
token, locked, err := store.Lock(ctx, "job:1", time.Minute)
err = store.Unlock(ctx, "job:1", token)
ttl, err := store.TTL(ctx, "key")
```
