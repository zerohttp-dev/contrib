# Redis SSE Example

This example broadcasts Server-Sent Events across server instances using Redis
Pub/Sub.

## Running the Example

Start Redis, then run two instances on different ports:

```bash
ADDR=:8080 go run .
ADDR=:8081 go run .
```

Open an event stream on each instance:

```bash
curl -N localhost:8080/events
curl -N localhost:8081/events
```

Publish to the `news` topic from either instance:

```bash
curl -X POST 'localhost:8080/publish?msg=hello'
```

Both streams receive the event, including the stream attached to the instance
that did not publish it.

Global broadcasts work the same way with `/events/all` and `/broadcast`:

```bash
curl -N localhost:8080/events/all
curl -X POST 'localhost:8081/broadcast?msg=everyone'
```

An instance only subscribes to a topic's Redis channel while it has local
subscribers, so `/events/all` connections do not create per-topic
subscriptions.

Published news events are stored in a Redis Stream and tagged with the `news`
topic, so additional topic-scoped replayers can share the same stream.
`WithReplay` holds live delivery while catching up, so events published during
replay are not lost. Reconnect with the last ID you received to replay missed
events:

```bash
curl -N -H 'Last-Event-ID: <id-from-a-previous-event>' localhost:8080/events
```

The example shares one metrics registry between the app and the broadcaster and
replayer, so `http://localhost:9090/metrics` exposes their counters and gauges.

## Sharing Redis and ordering

Channels and the stream default to the `zerohttp:sse:` namespace. Set
`ChannelPrefix` (or `NoPrefix`) and `StreamKey` so applications sharing a Redis
instance do not collide. `NoPrefix` affects Pub/Sub channels only; `StreamKey`
is always the full stream key.

Topics are trusted identifiers. If a topic comes from a request, authorize it
before subscribing or publishing, and include a tenant identifier in the topic
or use a per-tenant prefix.

Replay is ordered by Redis Stream ID. Pub/Sub delivery across publishers has no
total order guarantee, so live events can arrive in a different order than the
same events replayed from the stream.

`MaxLen` is stream-wide. Topic-scoped replayers that share one stream can evict
each other's entries when one topic is busy.
