// Package sse provides Redis-backed building blocks for zerohttp SSE.
//
// Broadcaster wraps an in-memory sse.Hub with Redis Pub/Sub so events reach
// connections attached to other server instances. Local delivery stays on the
// hub path; messages published by the same instance are skipped when they come
// back through Redis. InstanceID must be unique among running instances. A
// connection must be registered before it subscribes; subscriptions for
// unregistered connections are ignored, duplicate Register calls and Register
// or Subscribe after Close are ignored, and an SSE connection is single-use.
// An instance
// subscribes to a topic's Redis channel only while it has local subscribers for
// that topic, and subscription changes are reconciled against the live
// refcount so concurrent changes cannot invert. Failed subscription commands
// are retried in the background with backoff while local subscribers remain.
// Publish operations are
// bounded by PublishTimeout, and events above MaxEventBytes are dropped before
// they are delivered locally or published. A separate dispatcher bounds how
// long a slow local write can delay the Pub/Sub reader; when its queue is full,
// messages are dropped and reported through OnError. If the Pub/Sub channel
// closes unexpectedly, the error is reported through OnError and remote
// delivery stops; go-redis reconnects transient failures on its own. WaitReady
// reports when Redis confirms the initial subscription. Close closes local
// connections, is safe to call from OnError or hub callbacks, and does not wait
// for the subscriber goroutine to exit.
//
// ChannelPrefix defaults to "zerohttp:sse:" and namespaces Pub/Sub channels
// for an application on a shared Redis instance; NoPrefix disables the channel
// prefix. The Redis Stream uses a separate namespace: ReplayerConfig.StreamKey
// defaults to "zerohttp:sse:events" and ChannelPrefix does not affect it. Two
// applications that share a Redis database with these defaults collide on both
// Pub/Sub channels and stream entries, so one application can receive another's
// events and both share stream trimming. Set ChannelPrefix and StreamKey to
// application-specific values when Redis is shared, or use NoPrefix with a
// dedicated database. NoPrefix affects Pub/Sub channels only. Topics are
// trusted identifiers: they are used verbatim as Redis channel suffixes. Do not
// derive a topic from untrusted input without authorizing it first, and include
// a tenant identifier in the topic or a per-tenant prefix when topics span
// tenants.
//
// Replayer stores events in a Redis Stream so a reconnecting client can replay
// events after its Last-Event-ID. Pub/Sub is lossy, so store an event before
// broadcasting it when replay is required. Broadcaster.WithReplay subscribes
// and waits for Redis to confirm the subscription before replaying, buffers
// live events during catch-up within configured global and per-connection
// limits, and skips IDs that were already replayed, including when they arrive
// through Pub/Sub after replay finishes. Replay work is bounded per connection
// and across concurrent connections by MaxReplayEvents and the replay buffer
// byte limits, including full-history requests for Last-Event-ID 0-0. An
// unscoped replay deduplicates ordered Redis stream IDs by high-water mark;
// other IDs use a bounded recent window whose size is set by
// MaxReplayDedupIDs. A topic-scoped replay applies the high-water mark only to
// canonical stream IDs that include a sequence part and are at or after the
// replay's starting ID; IDs without a sequence part and IDs older than that
// point use the bounded exact window, so a small application-assigned numeric
// ID is not suppressed as if it were part of the replayed stream. Duplicate
// suppression is tracked per topic: a topic-scoped replay never suppresses
// events on another topic, including live events that arrive after replay
// finishes, so a live event is delivered even when its ID matches replayed
// history. Replay ends at the newest stream entry present when it starts, so
// events appended during replay are delivered live instead of extending
// catch-up. An invalid
// Last-Event-ID returns an error before the SSE response is committed. When
// Redis reports enough stream metadata (Redis 7 and later), a Last-Event-ID
// older than retained history also returns an error instead of silently
// skipping the gap. MaxConcurrentReplays bounds the number of simultaneous
// replays.
//
// Replay is ordered by Redis Stream ID. Pub/Sub delivery has no total order
// across publishers, so live events may arrive in a different order than a
// replay of the same events. ReplayerConfig.Topic tags stored events and
// filters Replay, so multiple topic-scoped replayers can share one stream;
// WithReplay rejects a topic-scoped replayer whose topic is not one of the live
// subscription topics. MaxLen is stream-wide: when topic-scoped replayers share
// a stream, a busy topic can evict another topic's entries. Stream operations
// are bounded by OperationTimeout, replay history is read in bounded pages and
// capped by MaxReplayEvents and MaxReplayBytes, which count every entry the
// replay processes, including skipped entries, and oversized events are
// rejected at Store time and skipped during Replay.
// When WriteTimeout is positive, the ResponseWriter must support write
// deadlines; wrappers around the standard writer must implement Unwrap to
// expose them.
//
// Broadcaster and Replayer expose counters through Stats. Config.Metrics
// mirrors them into a zerohttp metrics registry; the Broadcaster also reports
// the current connection count (including connections catching up) and
// catch-up buffer bytes as gauges.
// Metrics series use the configured instance, stream, and topic values as
// labels, so keep those bounded. OnError callbacks are called from multiple
// goroutines and panics from them are recovered. The Redis client is owned by
// the caller, is not closed by either type, and its TLS and ACL configuration
// remains the caller's responsibility.
//
// The broadcaster keeps one PubSub connection. Redis Cluster replicates Pub/Sub
// across nodes, but multi-shard redis.Ring does not; use a single-shard Ring or
// Redis Cluster for multi-instance topic delivery.
//
// The public API follows semantic versioning from the first tagged release.
package sse
