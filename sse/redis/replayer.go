package sse

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"time"

	"go.zerohttp.dev/zerohttp/v2/metrics"
	zsse "go.zerohttp.dev/zerohttp/v2/sse"

	"github.com/redis/go-redis/v9"
)

// StreamClient is the subset of Redis Streams operations used by Replayer. It
// accepts *redis.Client, *redis.ClusterClient, and redis.UniversalClient.
type StreamClient interface {
	XAdd(ctx context.Context, a *redis.XAddArgs) *redis.StringCmd
	XRange(ctx context.Context, stream, start, stop string) *redis.XMessageSliceCmd
	XRangeN(ctx context.Context, stream, start, stop string, count int64) *redis.XMessageSliceCmd
	XRevRangeN(ctx context.Context, stream, start, stop string, count int64) *redis.XMessageSliceCmd
}

var (
	_ StreamClient = (*redis.Client)(nil)
	_ StreamClient = (*redis.ClusterClient)(nil)
	_ StreamClient = redis.UniversalClient(nil)
)

// ReplayerConfig configures a Replayer.
type ReplayerConfig struct {
	// StreamKey is the Redis Stream that holds events. It namespaces the
	// application on a shared Redis instance independently of the
	// Broadcaster's ChannelPrefix. The default is shared by all applications
	// using the same Redis database, so set an application-specific value when
	// Redis is shared. Default: "zerohttp:sse:events".
	StreamKey string

	// Topic scopes the replayer to events stored with this topic. Store writes
	// the configured topic with each event, and Replay skips entries carrying a
	// different topic. Leave empty to store and replay every entry in the
	// stream, which is the right choice when each topic uses its own StreamKey.
	// Default: empty.
	Topic string

	// MaxLen bounds the stream length using approximate trimming. Trimming is
	// stream-wide, so when topic-scoped replayers share a stream, a busy topic
	// can evict another topic's entries. Zero uses the default; a negative
	// value disables trimming. Set a small value to bound memory use.
	// Default: 1000.
	MaxLen int64

	// OnError is called when Store cannot persist an event or Replay decodes a
	// malformed stored entry. Replay returns operation errors, including an
	// invalid Last-Event-ID, to the caller instead. Calls may come from
	// multiple goroutines; panics from the callback are recovered.
	OnError func(error)

	// OperationTimeout bounds each Redis operation issued by Store and Replay.
	// Zero uses the default; a negative value disables the bound. Default: 5s.
	OperationTimeout time.Duration

	// MaxEventBytes is the maximum encoded size of an event Store accepts.
	// Oversized events are dropped and reported through OnError. Zero uses the
	// default; a negative value disables the limit. Default: 1 MiB.
	MaxEventBytes int

	// MaxReplayEvents bounds the number of stream entries one Replay call
	// processes, including entries skipped because they belong to another
	// topic, exceed MaxEventBytes, or cannot be decoded. Charging skipped
	// entries keeps a stream full of irrelevant entries from making replay
	// iterate without bound. It also bounds the number of events sent, because
	// every sent event is processed. Zero uses the default; a negative value
	// disables the limit. Default: 10000.
	MaxReplayEvents int

	// MaxReplayBytes bounds the total encoded bytes one Replay call processes,
	// including entries it skips. The limit is checked before each entry is
	// examined, so a replay that needs more fails instead of scanning
	// unbounded history. Zero uses the default; a negative value disables the
	// limit. Default: 8 MiB.
	MaxReplayBytes int

	// Metrics, if set, receives the same counters exposed by Stats. Use
	// app.Metrics() or metrics.Config.Registry to share the application's
	// registry.
	Metrics metrics.Registry
}

// DefaultReplayerConfig is the default configuration for Replayer.
var DefaultReplayerConfig = ReplayerConfig{
	StreamKey:        "zerohttp:sse:events",
	MaxLen:           1000,
	OperationTimeout: 5 * time.Second,
	MaxEventBytes:    1 << 20,
	MaxReplayEvents:  10000,
	MaxReplayBytes:   8 << 20,
}

// ReplayerStats is a snapshot of Replayer counters. Counters are cumulative
// since the Replayer was created.
type ReplayerStats struct {
	// Stored is the number of events persisted to the stream.
	Stored uint64
	// Replayed is the number of events sent during Replay.
	Replayed uint64
	// StoreErrors is the number of failed XADD operations.
	StoreErrors uint64
	// ReplayErrors is the number of failed XRANGE operations.
	ReplayErrors uint64
	// DecodeErrors is the number of stored entries that could not be decoded.
	DecodeErrors uint64
	// Dropped is the number of events rejected by the size policy at Store
	// time, or skipped during Replay because the event field of a stored entry
	// exceeds MaxEventBytes.
	Dropped uint64
}

type replayerStats struct {
	stored       atomic.Uint64
	replayed     atomic.Uint64
	storeErrors  atomic.Uint64
	replayErrors atomic.Uint64
	decodeErrors atomic.Uint64
	dropped      atomic.Uint64
}

const (
	metricStored        = "sse_redis_replayer_stored_total"
	metricReplayed      = "sse_redis_replayer_replayed_total"
	metricStoreErrors   = "sse_redis_replayer_store_errors_total"
	metricReplayErrors  = "sse_redis_replayer_replay_errors_total"
	metricReplayDecode  = "sse_redis_replayer_decode_errors_total"
	metricReplayDropped = "sse_redis_replayer_dropped_total"
)

type replayerMetrics struct {
	stored       metrics.Counter
	replayed     metrics.Counter
	storeErrors  metrics.Counter
	replayErrors metrics.Counter
	decodeErrors metrics.Counter
	dropped      metrics.Counter
}

func newReplayerMetrics(reg metrics.Registry, stream, topic string) *replayerMetrics {
	if reg == nil {
		return nil
	}
	counter := func(name string) metrics.Counter {
		return reg.Counter(name, "stream", "topic").WithLabelValues(stream, topic)
	}
	return &replayerMetrics{
		stored:       counter(metricStored),
		replayed:     counter(metricReplayed),
		storeErrors:  counter(metricStoreErrors),
		replayErrors: counter(metricReplayErrors),
		decodeErrors: counter(metricReplayDecode),
		dropped:      counter(metricReplayDropped),
	}
}

// Replayer implements sse.Replayer using Redis Streams. Events stored here are
// shared across instances, so any instance can replay a reconnecting client's
// missed events.
type Replayer struct {
	client           StreamClient
	key              string
	topic            string
	maxLen           int64
	onError          func(error)
	operationTimeout time.Duration
	maxEventBytes    int
	maxReplayEvents  int
	maxReplayBytes   int
	stats            replayerStats
	metrics          *replayerMetrics
}

var _ zsse.Replayer = (*Replayer)(nil)

// TopicReplayer is implemented by replayers scoped to a single topic.
// Broadcaster.WithReplay uses it to reject a configuration where replay and
// live delivery would disagree about which events a connection receives.
type TopicReplayer interface {
	// ReplayTopic returns the topic the replayer is scoped to, or "" when it
	// replays every entry in the stream.
	ReplayTopic() string
}

var _ TopicReplayer = (*Replayer)(nil)

const (
	eventField = "event"
	topicField = "topic"

	// replayPageSize bounds how many stream entries are fetched and decoded per
	// XRANGE, so replaying a long stream does not allocate the whole history at
	// once.
	replayPageSize = 32

	// replayPageBytes bounds a replay page by estimated payload size. The page
	// entry count is reduced when MaxEventBytes is large, so a page stays near
	// this budget instead of multiplying the entry limit by the maximum event
	// size.
	replayPageBytes = 4 << 20
)

// NewReplayer creates a Redis Streams replayer. NewReplayer panics when client
// is nil or when more than one config is passed. The caller owns the client.
func NewReplayer(client StreamClient, cfg ...ReplayerConfig) *Replayer {
	if isNilClient(client) {
		panic("sse/redis: nil replayer client")
	}
	if len(cfg) > 1 {
		panic("sse/redis: at most one replayer config is accepted")
	}
	c := DefaultReplayerConfig
	if len(cfg) == 1 {
		user := cfg[0]
		if user.StreamKey != "" {
			c.StreamKey = user.StreamKey
		}
		if user.Topic != "" {
			c.Topic = user.Topic
		}
		if user.MaxLen != 0 {
			c.MaxLen = user.MaxLen
		}
		if user.OnError != nil {
			c.OnError = user.OnError
		}
		if user.OperationTimeout != 0 {
			c.OperationTimeout = user.OperationTimeout
		}
		if user.MaxEventBytes != 0 {
			c.MaxEventBytes = user.MaxEventBytes
		}
		if user.MaxReplayEvents != 0 {
			c.MaxReplayEvents = user.MaxReplayEvents
		}
		if user.MaxReplayBytes != 0 {
			c.MaxReplayBytes = user.MaxReplayBytes
		}
		if user.Metrics != nil {
			c.Metrics = user.Metrics
		}
	}
	return &Replayer{
		client:           client,
		key:              c.StreamKey,
		topic:            c.Topic,
		maxLen:           c.MaxLen,
		onError:          c.OnError,
		operationTimeout: c.OperationTimeout,
		maxEventBytes:    c.MaxEventBytes,
		maxReplayEvents:  c.MaxReplayEvents,
		maxReplayBytes:   c.MaxReplayBytes,
		metrics:          newReplayerMetrics(c.Metrics, c.StreamKey, c.Topic),
	}
}

// Store saves an event to the Redis Stream and returns it with the Redis
// Stream ID assigned. The ID is suitable for use as sse.Event.ID, so clients
// can send it back in Last-Event-ID.
//
// When Topic is configured, the event is tagged with it so a topic-scoped
// Replayer can filter a shared stream.
//
// Store cannot return an error because sse.Replayer does not allow one. When
// persistence fails, Store reports through OnError and returns the event
// unchanged.
func (r *Replayer) Store(event zsse.Event) zsse.Event {
	payload, err := json.Marshal(event)
	if err != nil {
		r.incDropped()
		r.report(fmt.Errorf("sse/redis: marshal event: %w", err))
		return event
	}
	if r.maxEventBytes > 0 && len(payload) > r.maxEventBytes {
		r.incDropped()
		r.report(fmt.Errorf(
			"sse/redis: event is %d bytes, exceeding MaxEventBytes %d; dropped",
			len(payload), r.maxEventBytes,
		))
		return event
	}

	args := &redis.XAddArgs{
		Stream: r.key,
		Values: map[string]any{
			eventField: payload,
			topicField: r.topic,
		},
	}
	if r.maxLen > 0 {
		args.MaxLen = r.maxLen
		args.Approx = true
	}

	ctx, cancel := r.operationContext()
	defer cancel()

	id, err := r.client.XAdd(ctx, args).Result()
	if err != nil {
		r.incStoreErrors()
		r.report(fmt.Errorf("sse/redis: store event: %w", err))
		return event
	}
	r.incStored()
	event.ID = id
	return event
}

// Replay sends every event after afterID to send in stream order, up to the
// newest entry present when Replay starts. Events appended while Replay runs
// are not chased: a busy stream would otherwise keep moving the end of the
// replay and delay live delivery indefinitely. An empty afterID replays from
// the beginning of the stream. An invalid afterID, or one older than retained
// history when Redis reports enough stream metadata, returns an error instead
// of silently skipping a gap. When Topic is configured, entries tagged with
// another topic are skipped. Stream history is read in bounded pages so a
// reconnect does not load the whole retained stream into memory at once.
// MaxReplayEvents and MaxReplayBytes bound the total replay work: they count
// every entry the replay processes, including entries skipped for another
// topic, for exceeding MaxEventBytes, or for a decode error, so skipped
// entries cannot be used to make replay scan unbounded data for free.
func (r *Replayer) Replay(afterID string, send func(zsse.Event) error) (int, error) {
	if err := r.ValidateReplayID(afterID); err != nil {
		return 0, err
	}
	if err := r.checkReplayGap(afterID); err != nil {
		return 0, err
	}

	start := "-"
	firstPage := true
	if afterID != "" {
		start = afterID
	}

	tail, err := r.replayTail()
	if err != nil {
		return 0, err
	}
	if tail == "" {
		return 0, nil
	}

	count := 0
	scanned := 0
	scannedBytes := 0
	fetchSize := max(r.pageSize(),
		// XRANGE includes start. With a page size of 1 every page would return
		// the entry at start again, so fetch one extra entry to guarantee
		// progress past it.
		2)
	for {
		ctx, cancel := r.operationContext()
		messages, err := r.client.XRangeN(ctx, r.key, start, tail, fetchSize).Result()
		cancel()
		if err != nil {
			r.incReplayErrors()
			return count, fmt.Errorf("sse/redis: replay range: %w", err)
		}
		if len(messages) == 0 {
			break
		}

		for i, msg := range messages {
			if firstPage && sameStreamID(msg.ID, afterID) {
				continue
			}
			// XRANGE starts inclusively, so a later page repeats the ID the
			// previous page ended on.
			if !firstPage && i == 0 && msg.ID == start {
				continue
			}

			// Every entry past the replay boundary consumes replay work, even
			// when it is skipped below. Charging skipped entries bounds the
			// scan of a stream whose entries are mostly irrelevant, which
			// otherwise lets an attacker make replay iterate unbounded data
			// without sending anything.
			raw, ok := msg.Values[eventField].(string)
			entryBytes := len(raw)
			if !ok {
				// A missing event field still costs the entry ID and decode
				// attempt; charge a small amount so the byte budget counts it.
				entryBytes = len(msg.ID)
			}
			scanned++
			if r.maxReplayEvents > 0 && scanned > r.maxReplayEvents {
				return count, fmt.Errorf(
					"sse/redis: replay exceeds MaxReplayEvents %d",
					r.maxReplayEvents,
				)
			}
			// Compare against the remaining budget instead of adding first, so
			// the accounting cannot overflow on 32-bit platforms.
			if r.maxReplayBytes > 0 && entryBytes > r.maxReplayBytes-scannedBytes {
				return count, fmt.Errorf(
					"sse/redis: replay exceeds MaxReplayBytes %d",
					r.maxReplayBytes,
				)
			}
			scannedBytes += entryBytes

			if r.topic != "" {
				topic, _ := msg.Values[topicField].(string)
				if topic != r.topic {
					continue
				}
			}

			if !ok {
				r.incDecodeErrors()
				r.report(fmt.Errorf("sse/redis: replay entry %q missing %q field", msg.ID, eventField))
				continue
			}
			if r.maxEventBytes > 0 && len(raw) > r.maxEventBytes {
				r.incDropped()
				r.report(fmt.Errorf(
					"sse/redis: replay entry %q is %d bytes, exceeding MaxEventBytes %d; skipped",
					msg.ID, len(raw), r.maxEventBytes,
				))
				continue
			}

			var event zsse.Event
			if err := json.Unmarshal([]byte(raw), &event); err != nil {
				r.incDecodeErrors()
				r.report(fmt.Errorf("sse/redis: decode replay entry %q: %w", msg.ID, err))
				continue
			}
			event.ID = msg.ID

			if err := send(event); err != nil {
				return count, err
			}
			count++
			r.incReplayed()
		}

		if len(messages) < int(fetchSize) || messages[len(messages)-1].ID == tail {
			break
		}
		start = messages[len(messages)-1].ID
		firstPage = false
	}
	return count, nil
}

// ValidateReplayID reports whether afterID is a valid Redis Stream ID. It
// implements zsse.ReplayIDValidator, so core WithReplay can reject an invalid
// ID before committing the SSE response.
func (r *Replayer) ValidateReplayID(afterID string) error {
	if afterID == "" {
		return nil
	}
	if _, ok := parseStreamID(afterID); !ok {
		return fmt.Errorf("sse/redis: invalid Last-Event-ID %q", afterID)
	}
	return nil
}

// preflightReplay validates afterID and checks retained history before the
// broadcaster creates the SSE response.
func (r *Replayer) preflightReplay(afterID string) error {
	if err := r.ValidateReplayID(afterID); err != nil {
		return err
	}
	return r.checkReplayGap(afterID)
}

// xinfoStreamer is implemented by Redis clients that can report stream
// metadata. It is optional so custom StreamClient implementations keep working.
type xinfoStreamer interface {
	XInfoStream(ctx context.Context, key string) *redis.XInfoStreamCmd
}

// checkReplayGap returns an error when afterID is older than retained history.
// It detects entries removed by XDEL through max-deleted-entry-id and entries
// removed by XTRIM or XADD MAXLEN through entries-added versus length and the
// oldest retained ID. Redis 7 and later report the fields; older servers
// cannot distinguish removed entries from a time gap, so the check is skipped
// there. Errors from the optional metadata lookup are ignored and left to the
// replay itself.
func (r *Replayer) checkReplayGap(afterID string) error {
	if afterID == "" {
		return nil
	}
	after, ok := parseStreamID(afterID)
	if !ok || after.ms == 0 {
		return nil
	}
	info, ok := r.client.(xinfoStreamer)
	if !ok {
		return nil
	}

	ctx, cancel := r.operationContext()
	defer cancel()
	stream, err := info.XInfoStream(ctx, r.key).Result()
	if err != nil {
		return nil
	}
	deleted := replayGap(after, stream.MaxDeletedEntryID)
	trimmed := trimmedGap(after, stream.FirstEntry.ID, stream.EntriesAdded, stream.Length)
	if !deleted && !trimmed {
		return nil
	}
	return fmt.Errorf(
		"sse/redis: Last-Event-ID %q predates entries that are no longer retained; replay cannot be gap-free",
		afterID,
	)
}

// replayGap reports whether entries after afterID were removed by XDEL.
func replayGap(after streamID, maxDeleted string) bool {
	deleted, ok := parseStreamID(maxDeleted)
	if !ok {
		return false
	}
	return after.before(deleted)
}

// trimmedGap reports whether trimming removed entries after afterID. Redis
// does not update max-deleted-entry-id for XTRIM or XADD MAXLEN, so compare
// the total number of entries added with the current length and the oldest
// retained ID.
func trimmedGap(after streamID, firstID string, entriesAdded, length int64) bool {
	if entriesAdded <= length {
		return false
	}
	if firstID == "" {
		// Entries were removed and none remain.
		return true
	}
	first, ok := parseStreamID(firstID)
	if !ok {
		return false
	}
	return after.before(first)
}

// pageSize bounds a replay page by entry count and by estimated payload size.
// A large MaxEventBytes reduces the entry count so one page stays near
// replayPageBytes.
func (r *Replayer) pageSize() int64 {
	size := int64(replayPageSize)
	if r.maxEventBytes > 0 {
		if n := int64(replayPageBytes / r.maxEventBytes); n < size {
			size = n
		}
	}
	if size < 1 {
		size = 1
	}
	return size
}

// replayTail returns the ID of the newest retained stream entry, or "" when
// the stream is empty. Replay uses it as a fixed end so concurrent XADDs
// cannot extend the replay.
func (r *Replayer) replayTail() (string, error) {
	ctx, cancel := r.operationContext()
	defer cancel()

	messages, err := r.client.XRevRangeN(ctx, r.key, "+", "-", 1).Result()
	if err != nil {
		r.incReplayErrors()
		return "", fmt.Errorf("sse/redis: replay tail: %w", err)
	}
	if len(messages) == 0 {
		return "", nil
	}
	return messages[0].ID, nil
}

// ReplayTopic returns the topic from ReplayerConfig.Topic.
func (r *Replayer) ReplayTopic() string {
	return r.topic
}

// Stats returns a snapshot of the replayer's counters.
func (r *Replayer) Stats() ReplayerStats {
	return ReplayerStats{
		Stored:       r.stats.stored.Load(),
		Replayed:     r.stats.replayed.Load(),
		StoreErrors:  r.stats.storeErrors.Load(),
		ReplayErrors: r.stats.replayErrors.Load(),
		DecodeErrors: r.stats.decodeErrors.Load(),
		Dropped:      r.stats.dropped.Load(),
	}
}

func (r *Replayer) operationContext() (context.Context, context.CancelFunc) {
	if r.operationTimeout > 0 {
		return context.WithTimeout(context.Background(), r.operationTimeout)
	}
	return context.Background(), func() {}
}

func (r *Replayer) incStored() {
	r.stats.stored.Add(1)
	if r.metrics != nil {
		r.metrics.stored.Inc()
	}
}

func (r *Replayer) incReplayed() {
	r.stats.replayed.Add(1)
	if r.metrics != nil {
		r.metrics.replayed.Inc()
	}
}

func (r *Replayer) incStoreErrors() {
	r.stats.storeErrors.Add(1)
	if r.metrics != nil {
		r.metrics.storeErrors.Inc()
	}
}

func (r *Replayer) incReplayErrors() {
	r.stats.replayErrors.Add(1)
	if r.metrics != nil {
		r.metrics.replayErrors.Inc()
	}
}

func (r *Replayer) incDecodeErrors() {
	r.stats.decodeErrors.Add(1)
	if r.metrics != nil {
		r.metrics.decodeErrors.Inc()
	}
}

func (r *Replayer) incDropped() {
	r.stats.dropped.Add(1)
	if r.metrics != nil {
		r.metrics.dropped.Inc()
	}
}

func (r *Replayer) report(err error) {
	if err == nil || r.onError == nil {
		return
	}
	// A panic in a user callback must not kill the caller's replay or store
	// path.
	defer func() { _ = recover() }()
	r.onError(err)
}
