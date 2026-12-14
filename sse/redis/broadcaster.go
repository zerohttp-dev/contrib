package sse

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.zerohttp.dev/zerohttp/v2/httpx"
	"go.zerohttp.dev/zerohttp/v2/metrics"
	zsse "go.zerohttp.dev/zerohttp/v2/sse"

	"github.com/redis/go-redis/v9"
)

// Client is the subset of Redis operations used by Broadcaster. It accepts
// *redis.Client, *redis.ClusterClient, and redis.UniversalClient.
//
// The broadcaster keeps one PubSub connection. Redis Cluster replicates
// Pub/Sub across nodes, but *redis.Ring shards it, so a multi-shard Ring
// delivers global broadcasts without delivering topic channels that hash to
// another shard. Use a single-shard Ring or Redis Cluster for multi-instance
// topic delivery.
type Client interface {
	Publish(ctx context.Context, channel string, message any) *redis.IntCmd
	Subscribe(ctx context.Context, channels ...string) *redis.PubSub
}

var (
	_ Client = (*redis.Client)(nil)
	_ Client = (*redis.ClusterClient)(nil)
	_ Client = redis.UniversalClient(nil)
)

// pubSubCommands is the Pub/Sub command subset used to reconcile topic
// subscriptions. *redis.PubSub implements it.
type pubSubCommands interface {
	Subscribe(ctx context.Context, channels ...string) error
	Unsubscribe(ctx context.Context, channels ...string) error
}

// Config configures a Broadcaster.
type Config struct {
	// ChannelPrefix is prepended to Redis Pub/Sub channel names. It namespaces
	// the application on a shared Redis instance. It does not affect the
	// Replayer's stream key. The default is shared by all applications using
	// the same Redis database, so set an application-specific value when Redis
	// is shared. Default: "zerohttp:sse:".
	ChannelPrefix string

	// NoPrefix disables the default channel namespace. Use it when channels
	// must not be prefixed, for example when the Redis client already selects a
	// dedicated database. When set, ChannelPrefix is ignored. NoPrefix affects
	// Pub/Sub channels only; the stream key is configured separately.
	NoPrefix bool

	// InstanceID identifies this process in published messages. Broadcasters
	// skip messages carrying their own ID to avoid delivering an event twice.
	// It must be unique among concurrently running instances; reusing an ID
	// makes those instances drop each other's events. A stable value such as a
	// pod name keeps metrics labels consistent across restarts.
	// Default: a random 128-bit hex string.
	InstanceID string

	// OnError is called for asynchronous errors, such as a failed publish, a
	// malformed message, an event over MaxEventBytes, a failed topic
	// subscription, size, or an unexpected Pub/Sub channel closure. Calls may
	// come from multiple goroutines. Close may be called from OnError; panics
	// from the callback are recovered.
	// Default: errors are dropped.
	OnError func(error)

	// PublishTimeout bounds how long Broadcast and BroadcastTo wait for Redis
	// to accept a published event. Zero uses the default; a negative value
	// disables the bound. Default: 5s.
	PublishTimeout time.Duration

	// SubscribeTimeout bounds how long WithReplay waits for Redis to confirm a
	// topic subscription before replaying, so events published during the
	// subscription round trip are not lost. Zero uses the default; a negative
	// value disables waiting and accepts the subscription race.
	// Default: 5s.
	SubscribeTimeout time.Duration

	// MessageQueueSize bounds the queue between the Pub/Sub reader and local
	// delivery. A separate dispatcher keeps subscription confirmations and
	// health checks responsive while a slow local client is written to. When
	// the queue is full, the message is dropped and reported through OnError
	// and Dropped. Zero uses the default; a negative value delivers
	// synchronously on the Pub/Sub reader goroutine. Default: 256.
	MessageQueueSize int

	// MaxConcurrentReplays bounds the number of connections replaying history
	// at the same time. A client that reconnects with Last-Event-ID can force a
	// full stream scan, so this bounds the work a burst of reconnects can
	// create. Requests above the limit fail before the SSE response is
	// committed. Zero uses the default; a negative value disables the limit.
	// Default: 64.
	MaxConcurrentReplays int

	// MaxEventBytes is the maximum encoded size of a wire message accepted for
	// delivery. It includes the instance ID, topic, and event fields. Events
	// above the limit are dropped locally and remotely and reported through
	// OnError. Zero uses the default; a negative value disables the limit.
	// Default: 1 MiB.
	MaxEventBytes int

	// MaxReplayBufferBytes bounds the events buffered across all connections
	// while Broadcaster.WithReplay catches up, and the total bytes being
	// replayed across concurrent connections. Exceeding it fails that replay
	// and closes the connection instead of growing memory or replay work
	// without bound. Zero uses the default; a negative value disables the
	// limit. Default: 8 MiB.
	MaxReplayBufferBytes int

	// MaxReplayBufferBytesPerConnection bounds the events buffered for one
	// connection during catch-up and the total bytes one replay may send, so
	// one slow or reconnecting client cannot consume the whole global budget.
	// Zero uses the default; a negative value disables the limit.
	// Default: 2 MiB.
	MaxReplayBufferBytesPerConnection int

	// MaxReplayEvents bounds the number of events one connection's replay may
	// send, so a full-history replay is bounded even when the events are small.
	// Zero uses the default; a negative value disables the limit.
	// Default: 10000.
	MaxReplayEvents int

	// MaxReplayDedupIDs bounds the number of replay IDs retained for duplicate
	// suppression when IDs cannot be ordered, and for every ID in a
	// topic-scoped replay. Unscoped replays deduplicate ordered Redis Stream
	// IDs with a high-water mark instead. Zero uses the default; a negative
	// value retains every ID, using memory proportional to the number of
	// replayed events. Default: 1024.
	MaxReplayDedupIDs int

	// WriteTimeout bounds local writes and replay catch-up writes. Zero uses
	// the default; a negative value disables the bound.
	// Default: sse.DefaultWriteTimeout.
	WriteTimeout time.Duration

	// OnBroadcast, if set, is called before a global event is delivered
	// locally. OnBroadcastTo is called before a topic event is delivered
	// locally. Both run on the delivering goroutine. Replayed and catch-up
	// events bypass these hooks because they were already delivered as
	// broadcasts.
	OnBroadcast   func(event zsse.Event)
	OnBroadcastTo func(topic string, event zsse.Event)

	// Metrics, if set, receives the same counters exposed by Stats. Use
	// app.Metrics() or metrics.Config.Registry to share the application's
	// registry.
	Metrics metrics.Registry
}

// DefaultConfig is the default configuration for Broadcaster.
var DefaultConfig = Config{
	ChannelPrefix:                     "zerohttp:sse:",
	PublishTimeout:                    5 * time.Second,
	SubscribeTimeout:                  5 * time.Second,
	MessageQueueSize:                  256,
	MaxConcurrentReplays:              64,
	MaxEventBytes:                     1 << 20,
	MaxReplayBufferBytes:              8 << 20,
	MaxReplayBufferBytesPerConnection: 2 << 20,
	MaxReplayEvents:                   defaultMaxReplayEvents,
	MaxReplayDedupIDs:                 defaultReplayDedupIDs,
	WriteTimeout:                      zsse.DefaultWriteTimeout,
}

// Stats is a snapshot of Broadcaster counters. Counters are cumulative since
// the Broadcaster was created.
type Stats struct {
	// Published is the number of events accepted by Redis for publishing.
	Published uint64
	// Received is the number of messages from other instances that were
	// accepted for local delivery. It counts accepted messages, not successful
	// writes to individual connections.
	Received uint64
	// PublishErrors is the number of failed Redis publishes.
	PublishErrors uint64
	// DecodeErrors is the number of Redis messages that could not be decoded.
	DecodeErrors uint64
	// Dropped is the number of events dropped by the size policy, rejected
	// because their channel and topic fields did not match, or dropped because
	// the local dispatch queue was full.
	Dropped uint64
	// ChannelCloses is the number of unexpected Pub/Sub channel closures.
	ChannelCloses uint64
	// ReplayOverflows is the number of connections whose catch-up buffer was
	// cleared because it exceeded a replay buffer limit.
	ReplayOverflows uint64
}

type broadcasterStats struct {
	published       atomic.Uint64
	received        atomic.Uint64
	publishErrors   atomic.Uint64
	decodeErrors    atomic.Uint64
	dropped         atomic.Uint64
	channelCloses   atomic.Uint64
	replayOverflows atomic.Uint64
}

const (
	metricPublished       = "sse_redis_broadcaster_published_total"
	metricReceived        = "sse_redis_broadcaster_received_total"
	metricPublishErrors   = "sse_redis_broadcaster_publish_errors_total"
	metricDecodeErrors    = "sse_redis_broadcaster_decode_errors_total"
	metricDropped         = "sse_redis_broadcaster_dropped_total"
	metricChannelCloses   = "sse_redis_broadcaster_channel_closes_total"
	metricConnections     = "sse_redis_broadcaster_connections"
	metricReplayBuffer    = "sse_redis_broadcaster_replay_buffer_bytes"
	metricReplayOverflows = "sse_redis_broadcaster_replay_buffer_overflows_total"
)

type broadcasterMetrics struct {
	published       metrics.Counter
	received        metrics.Counter
	publishErrors   metrics.Counter
	decodeErrors    metrics.Counter
	dropped         metrics.Counter
	channelCloses   metrics.Counter
	connections     metrics.Gauge
	replayBuffer    metrics.Gauge
	replayOverflows metrics.Counter
}

func newBroadcasterMetrics(reg metrics.Registry, instanceID string) *broadcasterMetrics {
	if reg == nil {
		return nil
	}
	counter := func(name string) metrics.Counter {
		return reg.Counter(name, "instance").WithLabelValues(instanceID)
	}
	gauge := func(name string) metrics.Gauge {
		return reg.Gauge(name, "instance").WithLabelValues(instanceID)
	}
	return &broadcasterMetrics{
		published:       counter(metricPublished),
		received:        counter(metricReceived),
		publishErrors:   counter(metricPublishErrors),
		decodeErrors:    counter(metricDecodeErrors),
		dropped:         counter(metricDropped),
		channelCloses:   counter(metricChannelCloses),
		connections:     gauge(metricConnections),
		replayBuffer:    gauge(metricReplayBuffer),
		replayOverflows: counter(metricReplayOverflows),
	}
}

// updateConnectionGauge publishes the current connection count, including
// connections still catching up. Callers must hold b.mu.
func (b *Broadcaster) updateConnectionGauge() {
	if b.metrics != nil {
		b.metrics.connections.Set(float64(len(b.conns)))
	}
}

// updateReplayBufferGauge publishes the current catch-up buffer accounting.
// Callers must hold b.mu.
func (b *Broadcaster) updateReplayBufferGauge() {
	if b.metrics != nil {
		b.metrics.replayBuffer.Set(float64(b.replayBufferBytes))
	}
}

func (b *Broadcaster) incReplayOverflow() {
	b.stats.replayOverflows.Add(1)
	if b.metrics != nil {
		b.metrics.replayOverflows.Inc()
	}
}

// wireMessage is the payload published to Redis.
type wireMessage struct {
	InstanceID string     `json:"instance_id"`
	Topic      string     `json:"topic"`
	Event      zsse.Event `json:"event"`
}

// Broadcaster implements sse.Broadcaster using Redis Pub/Sub for cross-instance
// delivery. An internal hub handles local connections; use the Broadcaster
// methods rather than reaching into it.
type Broadcaster struct {
	hub *zsse.Hub

	client                            Client
	pubsub                            *redis.PubSub
	subOps                            pubSubCommands
	prefix                            string
	instanceID                        string
	onError                           func(error)
	publishTimeout                    time.Duration
	subscribeTimeout                  time.Duration
	maxEventBytes                     int
	maxReplayBufferBytes              int
	maxReplayBufferBytesPerConnection int
	maxReplayEvents                   int
	maxReplayDedupIDs                 int
	stats                             broadcasterStats
	metrics                           *broadcasterMetrics

	// ready is closed once Redis confirms the global channel subscription.
	ready     chan struct{}
	readyOnce sync.Once

	// dispatch decouples local delivery from the Pub/Sub reader. Nil means
	// synchronous delivery on the reader goroutine.
	dispatch chan *redis.Message

	// replaySlots bounds concurrent replays. Nil means no limit.
	replaySlots chan struct{}

	// confirmMu guards subscription confirmation waiters. The run goroutine
	// closes a waiter when Redis confirms the matching channel command.
	confirmMu      sync.Mutex
	confirmWaiters map[subConfirmKey][]chan struct{}

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	// mu guards local connection bookkeeping. It is never held during Redis
	// network I/O.
	mu         sync.Mutex
	closed     bool
	conns      map[zsse.Connection]struct{}
	topicSubs  map[string]int
	connTopics map[zsse.Connection]map[string]struct{}

	// filterStates holds duplicate-suppression state for connections that
	// finished a replay. regWrappers maps a caller-owned connection to one
	// dedup wrapper per subscribed topic (plus the empty topic for global
	// broadcasts), so a delivery's topic is known when its ID is checked.
	// wrapperOrigins maps each wrapper back. All other bookkeeping stays keyed
	// by the caller-owned value.
	filterStates   map[zsse.Connection]*replayFilterState
	regWrappers    map[zsse.Connection]map[string]zsse.Connection
	wrapperOrigins map[zsse.Connection]zsse.Connection

	// redisMu serializes subscription reconciliation. reconcile reads the
	// desired state under mu and applies it under redisMu, so commands cannot
	// invert relative to refcount transitions even when callers race.
	redisMu     sync.Mutex
	appliedSubs map[string]bool
	subRetries  map[string]*subRetryState

	// replayMu gates local delivery against replay hold/resume transitions.
	// Delivery takes the read lock; starting and finishing a replay takes the
	// write lock. held contains connections catching up: their events are
	// buffered in connTopics' order instead of written to the hub.
	replayMu          sync.RWMutex
	held              map[zsse.Connection]*heldBuffer
	heldCount         atomic.Int64
	replayBufferBytes int

	// replayBytes counts the bytes being sent by in-flight replays, guarding
	// MaxReplayBufferBytes across concurrent connections. It is guarded by mu.
	replayBytes int

	closeOnce sync.Once
}

type heldBuffer struct {
	events   []heldEvent
	bytes    int
	overflow bool
}

// heldEvent is a live event buffered while a connection catches up. It records
// the topic so duplicate suppression can tell a replayed event apart from an
// event on a topic the replay did not cover.
type heldEvent struct {
	topic string
	event zsse.Event
}

// subConfirmKey identifies a pending subscription confirmation.
type subConfirmKey struct {
	channel string
	kind    string
}

// replayFilterState is shared by every dedup wrapper for one connection. The
// mutex serializes writes to the underlying connection across global and
// topic deliveries. The tracker is read-only once the replay finishes.
type replayFilterState struct {
	mu           sync.Mutex
	tracker      *replayTracker
	w            http.ResponseWriter
	writeTimeout time.Duration
}

// replayFilterConn suppresses events whose IDs were already replayed on this
// wrapper's topic. One wrapper is registered per topic, plus one for the empty
// global topic, so an ID replayed on one topic never suppresses the same ID on
// another topic. The wrappers are registered in the hub in place of the
// caller-owned connection once replay finishes, so Pub/Sub messages published
// during replay and still queued when it ends are not delivered a second time.
//
// Send also bounds writes with the broadcaster's WriteTimeout. The hub cannot
// apply its usual bounded write here because the wrapper, being outside the
// core sse package, cannot implement the hub's unexported write-timeout
// method.
type replayFilterConn struct {
	zsse.Connection

	state *replayFilterState
	topic string
}

func (c *replayFilterConn) Send(event zsse.Event) error {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()

	if c.state.tracker.duplicateTopic(c.topic, event.ID) {
		return nil
	}
	if c.state.writeTimeout > 0 {
		// The core SSE connection has its own configured write timeout and a
		// deadline-aware send path, so an external deadline here would clear
		// http.Server.WriteTimeout after the write.
		if _, ok := c.Connection.(interface{ SetWriteTimeout(time.Duration) }); ok {
			return c.Connection.Send(event)
		}
		if sender, ok := c.Connection.(interface {
			SendWithTimeout(zsse.Event, time.Duration) error
		}); ok {
			return sender.SendWithTimeout(event, c.state.writeTimeout)
		}
	}
	if c.state.writeTimeout > 0 && c.state.w != nil {
		rc := http.NewResponseController(c.state.w)
		if err := rc.SetWriteDeadline(time.Now().Add(c.state.writeTimeout)); err == nil {
			defer func() { _ = rc.SetWriteDeadline(time.Time{}) }()
		}
	}
	return c.Connection.Send(event)
}

// setStreamWriteTimeout applies timeout to connections that expose
// SetWriteTimeout. The interface is local so this module also builds against
// core releases that predate the method; replayFilterConn falls back to
// SendWithTimeout for those connections.
func setStreamWriteTimeout(conn zsse.Connection, timeout time.Duration) {
	if setter, ok := any(conn).(interface{ SetWriteTimeout(time.Duration) }); ok {
		setter.SetWriteTimeout(timeout)
	}
}

// subRetryState tracks a failed topic subscription command that is retried
// until it succeeds or the desired state changes.
type subRetryState struct {
	failures int
	next     time.Time
}

const (
	subRetryInterval = 500 * time.Millisecond
	subRetryMin      = time.Second
	subRetryMax      = 30 * time.Second
)

func subRetryBackoff(failures int) time.Duration {
	if failures < 1 {
		failures = 1
	}
	shift := min(failures-1, 5)
	backoff := subRetryMin << shift
	if backoff > subRetryMax || backoff <= 0 {
		return subRetryMax
	}
	return backoff
}

// replayTracker drops replay duplicates without retaining every replayed ID.
// Unscoped replays can order Redis Stream IDs and plain integers, so only the
// high-water mark is needed. A topic-scoped replay keeps a high-water mark for
// its own topic and keeps ordered IDs in a bounded recent set for its own
// topic as well. Every duplicate check is made against a known topic: buffered
// events carry their topic and the resumed wrappers are per-topic. The shared
// high-water mark is never applied across topics, so live events on the
// connection's other topics are not suppressed even though the replay did not
// cover them. Non-ordered IDs always use the bounded set; a negative limit
// retains every ID. In a scoped replay the high-water mark also requires a
// canonical stream ID with a sequence part, at or after the replay's starting
// ID, so a small application-assigned numeric ID is not mistaken for the
// replayed stream.
type replayTracker struct {
	// scope is the topic the replay was restricted to, or "" when the replay
	// covers every topic.
	scope     string
	last      streamID
	haveLast  bool
	floor     streamID
	haveFloor bool
	exact     map[string]struct{}
	order     []string
	limit     int
}

type streamID struct {
	ms  uint64
	seq uint64
}

const (
	defaultReplayDedupIDs  = 1024
	defaultMaxReplayEvents = 10000
)

func newReplayTracker(lastID string, limit int, scope string) *replayTracker {
	t := &replayTracker{scope: scope, limit: limit}
	if sid, ok := parseStreamID(lastID); ok {
		t.floor = sid
		t.haveFloor = true
	}
	t.record(lastID)
	return t
}

func (t *replayTracker) record(id string) {
	if id == "" {
		return
	}
	if sid, ok := parseStreamID(id); ok {
		if !t.haveLast || sid.after(t.last) {
			t.last = sid
		}
		t.haveLast = true
		if t.scope == "" {
			return
		}
		// A scoped replay also keeps the ID in the bounded window: the scope
		// topic's wrapper matches exactly as well as against the high-water
		// mark, so an ID that falls out of the high-water window is still
		// suppressed on its own topic.
	}
	if t.exact == nil {
		t.exact = make(map[string]struct{})
	}
	if _, ok := t.exact[id]; ok {
		return
	}
	if t.limit > 0 && len(t.order) == t.limit {
		delete(t.exact, t.order[0])
		t.order = t.order[1:]
	}
	t.exact[id] = struct{}{}
	t.order = append(t.order, id)
}

func (s streamID) after(other streamID) bool {
	return s.ms > other.ms || (s.ms == other.ms && s.seq > other.seq)
}

func (s streamID) before(other streamID) bool {
	return other.after(s)
}

func (t *replayTracker) duplicate(id string) bool {
	if id == "" {
		return false
	}
	if sid, ok := parseStreamID(id); ok && t.scope == "" && t.haveLast {
		return sid.ms < t.last.ms || (sid.ms == t.last.ms && sid.seq <= t.last.seq)
	}
	_, ok := t.exact[id]
	return ok
}

// duplicateTopic reports whether id was already replayed for topic. An event
// on another topic was not part of a topic-scoped replay, so it cannot be a
// duplicate even when its ID matches a replayed one. When the topic matches, a
// canonical stream ID with a sequence part, at or after the replay's starting
// ID, is compared against the replay's high-water mark, which may cover more
// IDs than the bounded window still retains. An ID without a sequence part, or
// one older than the starting ID, is compared exactly, so a small
// application-assigned numeric ID is not suppressed as if it were a stream ID.
func (t *replayTracker) duplicateTopic(topic, id string) bool {
	if t.scope == "" {
		return t.duplicate(id)
	}
	if topic != t.scope {
		return false
	}
	if sid, ok := parseStreamID(id); ok && t.haveLast {
		if _, _, hasSequence := strings.Cut(id, "-"); hasSequence &&
			(!t.haveFloor || !sid.before(t.floor)) {
			return sid.ms < t.last.ms || (sid.ms == t.last.ms && sid.seq <= t.last.seq)
		}
	}
	_, ok := t.exact[id]
	return ok
}

// sameStreamID reports whether a and b name the same stream entry, including
// when one omits the sequence part ("42" and "42-0").
func sameStreamID(a, b string) bool {
	sa, oka := parseStreamID(a)
	sb, okb := parseStreamID(b)
	return oka && okb && sa == sb
}

func parseStreamID(id string) (streamID, bool) {
	msPart, seqPart, hasSeq := strings.Cut(id, "-")
	ms, err := strconv.ParseUint(msPart, 10, 64)
	if err != nil {
		return streamID{}, false
	}
	var seq uint64
	if hasSeq {
		seq, err = strconv.ParseUint(seqPart, 10, 64)
		if err != nil {
			return streamID{}, false
		}
	}
	return streamID{ms: ms, seq: seq}, true
}

var _ zsse.Broadcaster = (*Broadcaster)(nil)

// New creates a Redis-backed broadcaster and starts its subscriber goroutine.
// The caller owns client and must close it separately. New panics when client
// is nil, when more than one config is passed, or when a config value is
// invalid. Redis confirms the initial subscription asynchronously; use
// WaitReady to wait for it before relying on cross-instance delivery.
func New(client Client, cfg ...Config) *Broadcaster {
	if isNilClient(client) {
		panic("sse/redis: nil client")
	}
	if len(cfg) > 1 {
		panic("sse/redis: at most one config is accepted")
	}
	c := DefaultConfig
	if len(cfg) == 1 {
		user := cfg[0]
		if user.NoPrefix {
			c.ChannelPrefix = ""
		} else if user.ChannelPrefix != "" {
			c.ChannelPrefix = user.ChannelPrefix
		}
		if user.InstanceID != "" {
			c.InstanceID = user.InstanceID
		}
		if user.OnError != nil {
			c.OnError = user.OnError
		}
		if user.PublishTimeout != 0 {
			c.PublishTimeout = user.PublishTimeout
		}
		if user.SubscribeTimeout != 0 {
			c.SubscribeTimeout = user.SubscribeTimeout
		}
		if user.MessageQueueSize != 0 {
			c.MessageQueueSize = user.MessageQueueSize
		}
		if user.MaxConcurrentReplays != 0 {
			c.MaxConcurrentReplays = user.MaxConcurrentReplays
		}
		if user.MaxEventBytes != 0 {
			c.MaxEventBytes = user.MaxEventBytes
		}
		if user.MaxReplayBufferBytes != 0 {
			c.MaxReplayBufferBytes = user.MaxReplayBufferBytes
		}
		if user.MaxReplayBufferBytesPerConnection != 0 {
			c.MaxReplayBufferBytesPerConnection = user.MaxReplayBufferBytesPerConnection
		}
		if user.MaxReplayEvents != 0 {
			c.MaxReplayEvents = user.MaxReplayEvents
		}
		if user.MaxReplayDedupIDs != 0 {
			c.MaxReplayDedupIDs = user.MaxReplayDedupIDs
		}
		if user.WriteTimeout != 0 {
			c.WriteTimeout = user.WriteTimeout
		}
		if user.OnBroadcast != nil {
			c.OnBroadcast = user.OnBroadcast
		}
		if user.OnBroadcastTo != nil {
			c.OnBroadcastTo = user.OnBroadcastTo
		}
		if user.Metrics != nil {
			c.Metrics = user.Metrics
		}
	}
	if c.InstanceID == "" {
		c.InstanceID = newInstanceID()
	}

	hub := zsse.NewHub()
	hub.WriteTimeout = c.WriteTimeout
	hub.OnBroadcast = c.OnBroadcast
	hub.OnBroadcastTo = c.OnBroadcastTo

	ctx, cancel := context.WithCancel(context.Background())
	b := &Broadcaster{
		hub:                               hub,
		client:                            client,
		prefix:                            c.ChannelPrefix,
		instanceID:                        c.InstanceID,
		onError:                           c.OnError,
		publishTimeout:                    c.PublishTimeout,
		subscribeTimeout:                  c.SubscribeTimeout,
		maxEventBytes:                     c.MaxEventBytes,
		maxReplayBufferBytes:              c.MaxReplayBufferBytes,
		maxReplayBufferBytesPerConnection: c.MaxReplayBufferBytesPerConnection,
		maxReplayEvents:                   c.MaxReplayEvents,
		maxReplayDedupIDs:                 c.MaxReplayDedupIDs,
		metrics:                           newBroadcasterMetrics(c.Metrics, c.InstanceID),
		ready:                             make(chan struct{}),
		confirmWaiters:                    make(map[subConfirmKey][]chan struct{}),
		ctx:                               ctx,
		cancel:                            cancel,
		done:                              make(chan struct{}),
		conns:                             make(map[zsse.Connection]struct{}),
		topicSubs:                         make(map[string]int),
		connTopics:                        make(map[zsse.Connection]map[string]struct{}),
		regWrappers:                       make(map[zsse.Connection]map[string]zsse.Connection),
		filterStates:                      make(map[zsse.Connection]*replayFilterState),
		wrapperOrigins:                    make(map[zsse.Connection]zsse.Connection),
		appliedSubs:                       make(map[string]bool),
		subRetries:                        make(map[string]*subRetryState),
		held:                              make(map[zsse.Connection]*heldBuffer),
	}
	if c.MessageQueueSize > 0 {
		b.dispatch = make(chan *redis.Message, c.MessageQueueSize)
	}
	if c.MaxConcurrentReplays > 0 {
		b.replaySlots = make(chan struct{}, c.MaxConcurrentReplays)
	}
	// The hub can unregister a connection on its own when a broadcast to it
	// fails. The hook releases that connection's Redis subscriptions too.
	b.hub.OnUnregister = b.releaseConn
	pubsub := client.Subscribe(ctx, b.channel(""))
	b.pubsub = pubsub
	b.subOps = pubsub
	go b.run(pubsub)
	if b.dispatch != nil {
		go b.dispatchMessages()
	}
	go b.retrySubscriptions()
	return b
}

// isNilClient reports whether client is nil or a typed nil pointer.
func isNilClient(client any) bool {
	if client == nil {
		return true
	}
	v := reflect.ValueOf(client)
	return v.Kind() == reflect.Pointer && v.IsNil()
}

// WaitReady waits until Redis confirms the broadcaster's global channel
// subscription, or until ctx is done. A broadcaster whose Pub/Sub connection
// closed before confirmation returns an error.
func (b *Broadcaster) WaitReady(ctx context.Context) error {
	select {
	case <-b.ready:
		return nil
	default:
	}
	select {
	case <-b.ready:
		return nil
	case <-b.done:
		return errors.New("sse/redis: broadcaster closed before its subscription was confirmed")
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Register adds a connection to the local hub. Register must be called before
// Subscribe for the connection; a Subscribe on an unregistered connection is
// ignored. Register is ignored after the Broadcaster is closed and for a
// connection that is already registered or catching up.
func (b *Broadcaster) Register(ctx context.Context, conn zsse.Connection) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	if _, exists := b.conns[conn]; exists {
		b.mu.Unlock()
		return
	}
	b.conns[conn] = struct{}{}
	b.hub.Register(ctx, conn)
	b.updateConnectionGauge()
	b.mu.Unlock()
}

// Unregister removes a connection from the local hub and releases any Redis
// topic subscriptions that only existed for it. The internal hub also calls the
// same cleanup when it unregisters a connection after a failed broadcast.
func (b *Broadcaster) Unregister(ctx context.Context, conn zsse.Connection) {
	b.mu.Lock()
	registered := b.hubConnsLocked(conn)
	b.mu.Unlock()

	for _, hubConn := range registered {
		b.hub.Unregister(ctx, hubConn)
	}
	b.releaseConn(conn)
}

// registeredLocked returns the hub value for conn and topic without creating a
// wrapper. Callers must hold b.mu.
func (b *Broadcaster) registeredLocked(conn zsse.Connection, topic string) zsse.Connection {
	if wrappers, ok := b.regWrappers[conn]; ok {
		if wrapper, ok := wrappers[topic]; ok {
			return wrapper
		}
	}
	return conn
}

// wrapperLocked returns the dedup wrapper for conn and topic, creating one when
// the connection finished a replay. It returns conn itself when the connection
// has no replay filter. Callers must hold b.mu.
func (b *Broadcaster) wrapperLocked(conn zsse.Connection, topic string) zsse.Connection {
	state := b.filterStates[conn]
	if state == nil {
		return conn
	}
	wrappers := b.regWrappers[conn]
	if wrappers == nil {
		wrappers = make(map[string]zsse.Connection)
		b.regWrappers[conn] = wrappers
	}
	if wrapper, ok := wrappers[topic]; ok {
		return wrapper
	}
	wrapper := &replayFilterConn{Connection: conn, state: state, topic: topic}
	wrappers[topic] = wrapper
	b.wrapperOrigins[wrapper] = conn
	return wrapper
}

// hubConnsLocked returns every value the hub holds for conn. Callers must hold
// b.mu.
func (b *Broadcaster) hubConnsLocked(conn zsse.Connection) []zsse.Connection {
	wrappers, ok := b.regWrappers[conn]
	if !ok || len(wrappers) == 0 {
		return []zsse.Connection{conn}
	}
	conns := make([]zsse.Connection, 0, len(wrappers))
	for _, wrapper := range wrappers {
		conns = append(conns, wrapper)
	}
	return conns
}

// Subscribe adds a connection to a local topic and, for the first local
// subscriber, to the topic's Redis channel. A connection the hub has already
// unregistered, for example after a failed broadcast, is not added again.
// Subscribe is ignored after the Broadcaster is closed.
func (b *Broadcaster) Subscribe(ctx context.Context, conn zsse.Connection, topic string) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	if _, ok := b.conns[conn]; !ok {
		b.mu.Unlock()
		return
	}
	// Keep the hub update under b.mu so concurrent unregistration either
	// removes this connection before the check above or removes the topic
	// after this call; it cannot miss a late re-add. A held connection is not
	// in the hub yet; resumeAfterReplay adds its tracked topics. A connection
	// that finished a replay subscribes through a per-topic wrapper so
	// duplicate suppression knows which topic the delivery belongs to.
	if _, held := b.held[conn]; !held {
		b.hub.Subscribe(ctx, b.wrapperLocked(conn, topic), topic)
	}
	if topic == "" {
		b.mu.Unlock()
		return
	}

	topics := b.connTopics[conn]
	if topics == nil {
		topics = make(map[string]struct{})
		b.connTopics[conn] = topics
	}
	if _, ok := topics[topic]; ok {
		b.mu.Unlock()
		return
	}
	topics[topic] = struct{}{}
	b.topicSubs[topic]++
	first := b.topicSubs[topic] == 1
	b.mu.Unlock()

	if first {
		b.reconcile(topic)
	}
}

// Unsubscribe removes a connection from a local topic and releases the Redis
// channel when no local subscribers remain. Duplicate subscribes are ignored,
// so an unmatched unsubscribe does not underflow the topic count.
func (b *Broadcaster) Unsubscribe(ctx context.Context, conn zsse.Connection, topic string) {
	b.mu.Lock()
	b.hub.Unsubscribe(ctx, b.registeredLocked(conn, topic), topic)
	if topic == "" {
		b.mu.Unlock()
		return
	}
	topics := b.connTopics[conn]
	if topics == nil {
		b.mu.Unlock()
		return
	}
	if _, ok := topics[topic]; !ok {
		b.mu.Unlock()
		return
	}
	delete(topics, topic)
	if len(topics) == 0 {
		delete(b.connTopics, conn)
	}
	// Drop the per-topic dedup wrapper with the subscription. The shared
	// filter state stays on the connection, so a re-subscribe creates a fresh
	// wrapper with the same tracker instead of retaining one per topic for the
	// life of the connection.
	if wrappers, ok := b.regWrappers[conn]; ok {
		if wrapper, ok := wrappers[topic]; ok {
			delete(wrappers, topic)
			delete(b.wrapperOrigins, wrapper)
			if len(wrappers) == 0 {
				delete(b.regWrappers, conn)
			}
		}
	}
	b.topicSubs[topic]--
	last := b.topicSubs[topic] <= 0
	if last {
		delete(b.topicSubs, topic)
	}
	b.mu.Unlock()

	if last {
		b.reconcile(topic)
	}
}

// releaseConn removes a connection's topic memberships and Redis
// subscriptions. It is called when the connection leaves the local hub,
// including when the hub removes it after a failed broadcast. It is safe to
// call more than once.
func (b *Broadcaster) releaseConn(conn zsse.Connection) {
	b.mu.Lock()
	// The hub may call this through OnUnregister with a dedup wrapper; map it
	// back to the caller-owned connection used as the bookkeeping key.
	origin := conn
	if original, ok := b.wrapperOrigins[conn]; ok {
		origin = original
	}
	registered := b.registeredLocked(origin, "")
	// Drop every wrapper mapping together with the connection they belong to.
	var wrappers []zsse.Connection
	for _, wrapper := range b.regWrappers[origin] {
		wrappers = append(wrappers, wrapper)
		delete(b.wrapperOrigins, wrapper)
	}
	delete(b.wrapperOrigins, conn)
	delete(b.wrapperOrigins, registered)
	delete(b.regWrappers, origin)
	delete(b.filterStates, origin)

	delete(b.conns, origin)
	if buf, held := b.held[origin]; held {
		b.replayBufferBytes -= buf.bytes
		b.heldCount.Add(-1)
	}
	delete(b.held, origin)
	b.updateConnectionGauge()
	// Empty-topic subscriptions are local-only and not tracked, so remove any
	// membership unconditionally.
	b.hub.Unsubscribe(b.ctx, registered, "")
	topics := b.connTopics[origin]
	delete(b.connTopics, origin)
	var reconcile []string
	for topic := range topics {
		// A Subscribe racing with this hook may have re-added the hub topic
		// after Hub.Unregister removed it, so remove it again.
		b.hub.Unsubscribe(b.ctx, registered, topic)
		b.topicSubs[topic]--
		if b.topicSubs[topic] <= 0 {
			delete(b.topicSubs, topic)
			reconcile = append(reconcile, topic)
		}
	}
	b.updateReplayBufferGauge()
	b.mu.Unlock()

	// Remove the topic wrappers from the hub after dropping the lock: each
	// Unregister may call back into releaseConn for a wrapper. The mapping
	// deletion above makes those nested calls no-ops for this connection.
	for _, wrapper := range wrappers {
		b.hub.Unregister(b.ctx, wrapper)
	}
	for _, topic := range reconcile {
		b.reconcile(topic)
	}
}

// reconcile applies the current desired Redis subscription state for topic.
// redisMu serializes the operations, and the desired state is read under mu at
// the time the operation runs. A concurrent subscribe and unsubscribe can
// therefore both call reconcile in either order without leaving the channel
// subscribed when the refcount is zero, or unsubscribed when it is positive.
// A failed command is retried in the background while the broadcaster is open.
func (b *Broadcaster) reconcile(topic string) {
	b.redisMu.Lock()
	issued, err := b.applySubscription(topic, false)
	b.redisMu.Unlock()
	if err == nil {
		// A no-op reconcile must not clear a retry scheduled for an earlier
		// failed command. The desired and requested states match, but Redis
		// may not have applied the subscription, so the retry still matters.
		if issued {
			b.clearSubRetry(topic)
		}
		return
	}
	b.subscriptionFailed(topic, err)
}

// subscriptionFailed records a failed subscription command and reports it.
func (b *Broadcaster) subscriptionFailed(topic string, err error) {
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if closed {
		// Any failure after Close is shutdown-related; Close owns the PubSub.
		return
	}
	b.scheduleSubRetry(topic)
	b.report(fmt.Errorf("sse/redis: reconcile %q: %w", topic, err))
}

// applySubscription issues the command needed to match appliedSubs to the
// desired refcount. When force is set, the command is issued even when the
// desired and applied states match, which is how a previously failed command
// is retried. Callers must hold redisMu.
func (b *Broadcaster) applySubscription(topic string, force bool) (bool, error) {
	b.mu.Lock()
	want := b.topicSubs[topic] > 0
	closed := b.closed
	ops := b.subOps
	b.mu.Unlock()

	if closed || ops == nil || (!force && want == b.appliedSubs[topic]) {
		return false, nil
	}

	var err error
	if want {
		err = ops.Subscribe(b.ctx, b.channel(topic))
	} else {
		err = ops.Unsubscribe(b.ctx, b.channel(topic))
	}
	// go-redis updates its resubscribe set before reporting the command
	// error. Record the requested state even on failure so a later
	// transition still issues the opposite command; otherwise a failed
	// subscribe could leave the channel subscribed after the last local
	// subscriber leaves.
	if want {
		b.appliedSubs[topic] = true
	} else {
		delete(b.appliedSubs, topic)
	}
	return true, err
}

// subscribeAndWait forces a topic subscription and waits for Redis to confirm
// it. Forcing matters when an earlier command failed: appliedSubs records the
// requested state, so a normal reconcile would treat the subscription as
// already applied even though Redis may not have it.
func (b *Broadcaster) subscribeAndWait(topic string) error {
	if b.subscribeTimeout < 0 {
		b.reconcile(topic)
		return nil
	}
	channel := b.channel(topic)
	key := subConfirmKey{channel: channel, kind: "subscribe"}
	waiter := b.addConfirmWaiter(key)
	defer b.removeConfirmWaiter(key, waiter)

	b.redisMu.Lock()
	err := b.forceSubscribe(topic)
	b.redisMu.Unlock()
	if err == nil {
		err = b.waitConfirm(waiter)
	}
	if err != nil {
		b.subscriptionFailed(topic, err)
		return err
	}
	b.clearSubRetry(topic)
	return nil
}

// forceSubscribe issues SUBSCRIBE for topic and records the requested state.
// Callers must hold redisMu.
func (b *Broadcaster) forceSubscribe(topic string) error {
	b.mu.Lock()
	ops := b.subOps
	closed := b.closed
	b.mu.Unlock()
	if closed || ops == nil {
		return errors.New("sse/redis: broadcaster is closed")
	}
	err := ops.Subscribe(b.ctx, b.channel(topic))
	b.appliedSubs[topic] = true
	return err
}

// addConfirmWaiter registers interest in the next confirmation for key.
// Multiple replays can wait on the same channel, so waiters are a list.
func (b *Broadcaster) addConfirmWaiter(key subConfirmKey) chan struct{} {
	waiter := make(chan struct{})
	b.confirmMu.Lock()
	b.confirmWaiters[key] = append(b.confirmWaiters[key], waiter)
	b.confirmMu.Unlock()
	return waiter
}

// removeConfirmWaiter drops a waiter that was not confirmed in time.
func (b *Broadcaster) removeConfirmWaiter(key subConfirmKey, waiter chan struct{}) {
	b.confirmMu.Lock()
	waiters := b.confirmWaiters[key]
	for i, candidate := range waiters {
		if candidate != waiter {
			continue
		}
		waiters = append(waiters[:i], waiters[i+1:]...)
		break
	}
	if len(waiters) == 0 {
		delete(b.confirmWaiters, key)
	} else {
		b.confirmWaiters[key] = waiters
	}
	b.confirmMu.Unlock()
}

// observeSubscription records a Pub/Sub subscription confirmation. It closes
// the global readiness signal and wakes a matching waiter.
func (b *Broadcaster) observeSubscription(sub *redis.Subscription) {
	if sub == nil {
		return
	}
	if sub.Kind == "subscribe" && sub.Channel == b.channel("") {
		b.readyOnce.Do(func() { close(b.ready) })
	}
	key := subConfirmKey{channel: sub.Channel, kind: sub.Kind}
	b.confirmMu.Lock()
	waiters := b.confirmWaiters[key]
	delete(b.confirmWaiters, key)
	for _, waiter := range waiters {
		close(waiter)
	}
	b.confirmMu.Unlock()
}

// waitConfirm waits for a subscription confirmation, bounded by
// SubscribeTimeout.
func (b *Broadcaster) waitConfirm(waiter chan struct{}) error {
	timer := time.NewTimer(b.subscribeTimeout)
	defer timer.Stop()
	select {
	case <-waiter:
		return nil
	case <-b.ctx.Done():
		return errors.New("sse/redis: broadcaster is closed")
	case <-timer.C:
		return fmt.Errorf(
			"sse/redis: timed out after %v waiting for subscription confirmation",
			b.subscribeTimeout,
		)
	}
}

// waitReady waits for the global channel confirmation, bounded by
// SubscribeTimeout. A negative timeout disables the wait.
func (b *Broadcaster) waitReady() error {
	if b.subscribeTimeout < 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(b.ctx, b.subscribeTimeout)
	defer cancel()
	return b.WaitReady(ctx)
}

func (b *Broadcaster) clearSubRetry(topic string) {
	b.mu.Lock()
	delete(b.subRetries, topic)
	b.mu.Unlock()
}

func (b *Broadcaster) scheduleSubRetry(topic string) {
	b.mu.Lock()
	state := b.subRetries[topic]
	if state == nil {
		state = &subRetryState{}
		b.subRetries[topic] = state
	}
	state.failures++
	state.next = time.Now().Add(subRetryBackoff(state.failures))
	b.mu.Unlock()
}

// retrySubscriptions retries topic subscription commands that failed while the
// broadcaster is open. Without it, a command that fails on a live connection
// could leave the instance missing remote events until the local refcount
// drops to zero and subscribes again.
func (b *Broadcaster) retrySubscriptions() {
	ticker := time.NewTicker(subRetryInterval)
	defer ticker.Stop()

	for {
		select {
		case <-b.ctx.Done():
			return
		case now := <-ticker.C:
			b.mu.Lock()
			var due []string
			for topic, state := range b.subRetries {
				if !now.Before(state.next) {
					due = append(due, topic)
				}
			}
			b.mu.Unlock()
			for _, topic := range due {
				b.retrySubscription(topic)
			}
		}
	}
}

func (b *Broadcaster) retrySubscription(topic string) {
	b.redisMu.Lock()
	b.mu.Lock()
	state, ok := b.subRetries[topic]
	if !ok || b.closed || b.subOps == nil || time.Now().Before(state.next) {
		b.mu.Unlock()
		b.redisMu.Unlock()
		return
	}
	b.mu.Unlock()

	_, err := b.applySubscription(topic, true)
	b.redisMu.Unlock()
	if err == nil {
		b.clearSubRetry(topic)
		return
	}
	b.subscriptionFailed(topic, err)
}

// Broadcast sends an event to all local connections and publishes it for the
// other instances. Broadcasts after Close are ignored.
func (b *Broadcaster) Broadcast(ctx context.Context, event zsse.Event) {
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if closed {
		return
	}
	data, ok := b.prepare("", event)
	if !ok {
		return
	}
	b.deliverLocal(ctx, "", event)
	b.publishData(ctx, b.channel(""), data)
}

// BroadcastTo sends an event to local subscribers of topic and publishes it
// for the other instances. An empty topic is a global broadcast, equivalent to
// Broadcast, because the global channel has no topic. Broadcasts after Close
// are ignored.
func (b *Broadcaster) BroadcastTo(ctx context.Context, topic string, event zsse.Event) {
	if topic == "" {
		b.Broadcast(ctx, event)
		return
	}
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if closed {
		return
	}
	data, ok := b.prepare(topic, event)
	if !ok {
		return
	}
	b.deliverLocal(ctx, topic, event)
	b.publishData(ctx, b.channel(topic), data)
}

// WithReplay creates an SSE connection, registers and subscribes it, and
// replays events after the request's Last-Event-ID before releasing live
// delivery. Live events for the subscription are buffered during replay and
// flushed in order afterwards; events whose ID was already replayed on the
// same topic are skipped, including when a publisher rebroadcasts them after
// replay finishes. An ID replayed on one topic does not suppress the same ID
// on another topic. Pass an empty topic for the global stream. Multiple topics
// may be supplied.
//
// A replayer scoped to a topic (see TopicReplayer) must replay a topic that is
// also one of the live subscription topics; otherwise replay and live delivery
// would cover different event sets. The mismatch is reported before any
// response bytes are written.
//
// Without a Last-Event-ID header, WithReplay registers and subscribes the
// connection without holding delivery.
func (b *Broadcaster) WithReplay(w http.ResponseWriter, r *http.Request, replayer zsse.Replayer, topics ...string) (*zsse.SSE, error) {
	lastID := r.Header.Get(httpx.HeaderLastEventId)
	if lastID != "" {
		if replayer == nil {
			return nil, errors.New("sse/redis: Last-Event-ID header present but no replayer configured")
		}
		if scoped, ok := replayer.(TopicReplayer); ok {
			topic := scoped.ReplayTopic()
			if topic == "" && len(topics) > 0 {
				return nil, errors.New(
					"sse/redis: replayer replays every topic and cannot be scoped to the requested topics")
			}
			if topic != "" && !slices.Contains(topics, topic) {
				return nil, fmt.Errorf(
					"sse/redis: replayer is scoped to topic %q, which is not one of the subscription topics",
					topic,
				)
			}
		}
		// Take a replay slot before validation and preflight so a burst of
		// requests cannot multiply metadata lookups.
		if b.replaySlots != nil {
			select {
			case b.replaySlots <- struct{}{}:
				defer func() { <-b.replaySlots }()
			default:
				return nil, errors.New("sse/redis: too many concurrent replays")
			}
		}
		// Validate before creating the stream so an invalid ID can still return
		// a normal HTTP error instead of failing after the response is committed.
		if validator, ok := replayer.(zsse.ReplayIDValidator); ok {
			if err := validator.ValidateReplayID(lastID); err != nil {
				return nil, err
			}
		}
		if preflight, ok := replayer.(interface{ preflightReplay(string) error }); ok {
			if err := preflight.preflightReplay(lastID); err != nil {
				return nil, err
			}
		}
	}

	stream, err := zsse.New(w, r)
	if err != nil {
		return nil, err
	}
	// Apply the broadcaster's write bound to the connection so replay sends,
	// catch-up sends, and later heartbeats all use the same deadline. The
	// setter is optional so this module also builds against core releases
	// without it; replayFilterConn falls back to SendWithTimeout.
	setStreamWriteTimeout(stream, b.hub.WriteTimeout)
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if closed {
		_ = stream.Close()
		return nil, errors.New("sse/redis: broadcaster is closed")
	}
	if lastID == "" {
		b.Register(r.Context(), stream)
		for _, topic := range topics {
			if topic != "" {
				b.Subscribe(r.Context(), stream, topic)
			}
		}
		return stream, nil
	}

	if err := b.holdForReplay(stream, topics); err != nil {
		b.releaseConn(stream)
		_ = stream.Close()
		return nil, err
	}

	budget := &replayBudget{
		maxEvents: b.maxReplayEvents,
		maxBytes:  b.maxReplayBufferBytesPerConnection,
		maxTotal:  b.maxReplayBufferBytes,
	}
	defer b.releaseReplayBytes(budget)

	replayed := newReplayTracker(lastID, b.maxReplayDedupIDs, replayScope(replayer))
	_, err = replayer.Replay(lastID, func(event zsse.Event) error {
		if err := b.checkReplayEventSize(event); err != nil {
			return err
		}
		if err := b.chargeReplay(budget, event); err != nil {
			return err
		}
		replayed.record(event.ID)
		return b.sendDuringReplay(w, stream, event)
	})
	if err == nil {
		err = b.resumeAfterReplay(w, stream, replayed)
	}
	if err != nil {
		b.releaseConn(stream)
		_ = stream.Close()
		return nil, fmt.Errorf("sse/redis: replay: %w", err)
	}
	return stream, nil
}

// replayScope returns the topic a replayer is scoped to, or "" when the replay
// covers every topic.
func replayScope(replayer zsse.Replayer) string {
	if scoped, ok := replayer.(TopicReplayer); ok {
		return scoped.ReplayTopic()
	}
	return ""
}

// replayBudget tracks the work one WithReplay call may perform. The byte
// limits are the same ones that bound catch-up buffering: a replay may send at
// most MaxReplayBufferBytesPerConnection itself and counts toward
// MaxReplayBufferBytes across concurrent replays. MaxReplayEvents bounds the
// event count independently, so a full-history replay of tiny events is also
// bounded.
type replayBudget struct {
	maxEvents int
	maxBytes  int
	maxTotal  int

	events int
	bytes  int
	total  int
}

// chargeReplay reserves room for event before it is sent, failing the replay
// when a byte or event budget would be exceeded. It is called from the
// replayer's send callback, so at most one event is over budget and never
// reaches the client.
func (b *Broadcaster) chargeReplay(budget *replayBudget, event zsse.Event) error {
	if budget.maxEvents > 0 && budget.events >= budget.maxEvents {
		return fmt.Errorf("sse/redis: replay exceeds MaxReplayEvents %d", budget.maxEvents)
	}
	cost := replayEventCost(event)
	if budget.maxBytes > 0 && budget.bytes+cost > budget.maxBytes {
		return fmt.Errorf(
			"sse/redis: replay exceeds MaxReplayBufferBytesPerConnection %d",
			budget.maxBytes,
		)
	}
	if budget.maxTotal > 0 {
		b.mu.Lock()
		exceeded := b.replayBytes+cost > budget.maxTotal
		if !exceeded {
			b.replayBytes += cost
		}
		b.mu.Unlock()
		if exceeded {
			return fmt.Errorf(
				"sse/redis: replay exceeds MaxReplayBufferBytes %d across connections",
				budget.maxTotal,
			)
		}
		budget.total += cost
	}
	budget.bytes += cost
	budget.events++
	return nil
}

// releaseReplayBytes returns the global replay budget reserved by a finished
// replay. It is safe to call more than once.
func (b *Broadcaster) releaseReplayBytes(budget *replayBudget) {
	if budget.total == 0 {
		return
	}
	b.mu.Lock()
	b.replayBytes -= budget.total
	budget.total = 0
	b.mu.Unlock()
}

// holdForReplay registers and subscribes a connection without adding it to the
// local hub, so deliverLocal buffers its events until replay finishes.
func (b *Broadcaster) holdForReplay(conn zsse.Connection, configured []string) error {
	b.replayMu.Lock()
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		b.replayMu.Unlock()
		return errors.New("sse/redis: broadcaster is closed")
	}
	b.conns[conn] = struct{}{}
	b.held[conn] = &heldBuffer{}
	b.heldCount.Add(1)
	b.updateConnectionGauge()
	var subscribed []string
	for _, topic := range configured {
		if topic == "" {
			continue
		}
		topics := b.connTopics[conn]
		if topics == nil {
			topics = make(map[string]struct{})
			b.connTopics[conn] = topics
		}
		if _, ok := topics[topic]; ok {
			continue
		}
		topics[topic] = struct{}{}
		b.topicSubs[topic]++
		subscribed = append(subscribed, topic)
	}
	b.mu.Unlock()
	b.replayMu.Unlock()

	// Wait for the global subscription before reading the stream tail.
	// Otherwise an event published between the tail read and the server
	// applying SUBSCRIBE would be neither replayed nor delivered live.
	if err := b.waitReady(); err != nil {
		return fmt.Errorf("sse/redis: wait for subscription: %w", err)
	}
	for _, topic := range subscribed {
		if err := b.subscribeAndWait(topic); err != nil {
			return fmt.Errorf("sse/redis: subscribe %q: %w", topic, err)
		}
	}
	return nil
}

// resumeAfterReplay flushes buffered live events while continuing to buffer
// new ones, then atomically registers per-topic dedup wrappers for the
// connection in the local hub. The wrappers stay registered so events that
// were published during replay and are still queued in the Pub/Sub channel
// are not delivered twice. Each wrapper carries its topic, so a replayed ID on
// one topic cannot suppress the same ID on another.
func (b *Broadcaster) resumeAfterReplay(w http.ResponseWriter, conn zsse.Connection, replayed *replayTracker) error {
	for {
		b.replayMu.Lock()
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			b.replayMu.Unlock()
			return errors.New("broadcaster closed during replay")
		}
		if _, ok := b.conns[conn]; !ok {
			b.mu.Unlock()
			b.replayMu.Unlock()
			return errors.New("connection unregistered during replay")
		}
		buf := b.held[conn]
		batch := buf.events
		buf.events = nil
		b.replayBufferBytes -= buf.bytes
		buf.bytes = 0
		b.updateReplayBufferGauge()
		if buf.overflow {
			delete(b.held, conn)
			b.heldCount.Add(-1)
			b.mu.Unlock()
			b.replayMu.Unlock()
			return fmt.Errorf(
				"replay buffer exceeded limits (per connection %d, total %d)",
				b.maxReplayBufferBytesPerConnection, b.maxReplayBufferBytes,
			)
		}
		if len(batch) == 0 {
			delete(b.held, conn)
			b.heldCount.Add(-1)
			b.filterStates[conn] = &replayFilterState{
				tracker:      replayed,
				w:            w,
				writeTimeout: b.hub.WriteTimeout,
			}
			// The global wrapper is registered for Broadcast, and each topic
			// wrapper is subscribed separately so dedup sees the topic.
			b.hub.Register(b.ctx, b.wrapperLocked(conn, ""))
			for topic := range b.connTopics[conn] {
				b.hub.Subscribe(b.ctx, b.wrapperLocked(conn, topic), topic)
			}
			b.mu.Unlock()
			b.replayMu.Unlock()
			return nil
		}
		b.mu.Unlock()
		b.replayMu.Unlock()

		for _, held := range batch {
			if replayed.duplicateTopic(held.topic, held.event.ID) {
				continue
			}
			if err := b.sendDuringReplay(w, conn, held.event); err != nil {
				return err
			}
		}
	}
}

// sendDuringReplay bounds replay and catch-up writes with WriteTimeout so a
// slow client cannot block catch-up indefinitely. It fails closed when the
// ResponseWriter does not support write deadlines; set WriteTimeout negative
// to allow writers without deadline support.
func (b *Broadcaster) sendDuringReplay(w http.ResponseWriter, conn zsse.Connection, event zsse.Event) error {
	if b.hub.WriteTimeout <= 0 {
		return conn.Send(event)
	}
	// The core SSE implementation applies the timeout itself, so it never
	// overwrites a deadline with a longer one. Custom connections keep the
	// explicit deadline and fail closed when they cannot honor it.
	if sender, ok := conn.(interface {
		SendWithTimeout(zsse.Event, time.Duration) error
	}); ok {
		return sender.SendWithTimeout(event, b.hub.WriteTimeout)
	}
	rc := http.NewResponseController(w)
	if err := rc.SetWriteDeadline(time.Now().Add(b.hub.WriteTimeout)); err != nil {
		return fmt.Errorf("set replay write deadline: %w", err)
	}
	defer func() { _ = rc.SetWriteDeadline(time.Time{}) }()
	return conn.Send(event)
}

// checkReplayEventSize enforces MaxEventBytes for events produced by a
// replayer. The built-in Replayer bounds stored events, but a custom replayer
// can return arbitrary events.
func (b *Broadcaster) checkReplayEventSize(event zsse.Event) error {
	if b.maxEventBytes <= 0 {
		return nil
	}
	data, err := json.Marshal(event)
	if err != nil {
		b.incDropped()
		err = fmt.Errorf("sse/redis: marshal replayed event: %w", err)
		b.report(err)
		return err
	}
	if len(data) <= b.maxEventBytes {
		return nil
	}
	b.incDropped()
	err = fmt.Errorf(
		"sse/redis: replayed event is %d bytes, exceeding MaxEventBytes %d",
		len(data), b.maxEventBytes,
	)
	b.report(err)
	return err
}

func replayEventCost(event zsse.Event) int {
	// Charge the payload plus a fixed per-entry overhead for slice and Event
	// bookkeeping, so tiny events still consume buffer capacity.
	return len(event.ID) + len(event.Name) + len(event.Data) + 128
}

// ConnectionCount returns the number of local connections, including
// connections still catching up.
func (b *Broadcaster) ConnectionCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.conns)
}

// TopicCount returns the number of local connections subscribed to topic,
// including connections still catching up.
func (b *Broadcaster) TopicCount(topic string) int {
	if topic == "" {
		// Empty-topic subscriptions are local-only and not tracked with the
		// Redis refcounts.
		return b.hub.TopicCount(topic)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.topicSubs[topic]
}

// Stats returns a snapshot of the broadcaster's counters.
func (b *Broadcaster) Stats() Stats {
	return Stats{
		Published:       b.stats.published.Load(),
		Received:        b.stats.received.Load(),
		PublishErrors:   b.stats.publishErrors.Load(),
		DecodeErrors:    b.stats.decodeErrors.Load(),
		Dropped:         b.stats.dropped.Load(),
		ChannelCloses:   b.stats.channelCloses.Load(),
		ReplayOverflows: b.stats.replayOverflows.Load(),
	}
}

// Close initiates shutdown, closes the PubSub connection, and closes local SSE
// connections. It is safe to call more than once and from OnError or hub
// callbacks. Close does not wait for the subscriber goroutine to exit, so a
// callback running on that goroutine cannot deadlock shutdown; the goroutine
// exits asynchronously once the PubSub connection closes. Close does not close
// the Redis client.
func (b *Broadcaster) Close() error {
	var err error
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closed = true
		pubsub := b.pubsub
		b.pubsub = nil
		b.subOps = nil
		b.cancel()
		origins := make([]zsse.Connection, 0, len(b.conns))
		var conns []zsse.Connection
		for conn := range b.conns {
			origins = append(origins, conn)
			conns = append(conns, b.hubConnsLocked(conn)...)
		}
		b.mu.Unlock()

		if pubsub != nil {
			if closeErr := pubsub.Close(); !errors.Is(closeErr, redis.ErrClosed) {
				err = closeErr
			}
		}
		for _, conn := range conns {
			b.hub.Unregister(b.ctx, conn)
		}
		for _, conn := range origins {
			_ = conn.Close()
		}
	})
	return err
}

// channel returns the Redis channel for a topic. The empty topic uses the
// global channel.
func (b *Broadcaster) channel(topic string) string {
	return b.prefix + topic
}

// prepare encodes the wire message and applies the size policy before anything
// is delivered locally.
func (b *Broadcaster) prepare(topic string, event zsse.Event) ([]byte, bool) {
	data, err := json.Marshal(wireMessage{
		InstanceID: b.instanceID,
		Topic:      topic,
		Event:      event,
	})
	if err != nil {
		b.incDropped()
		b.report(fmt.Errorf("sse/redis: marshal event: %w", err))
		return nil, false
	}
	if b.maxEventBytes > 0 && len(data) > b.maxEventBytes {
		b.incDropped()
		b.report(fmt.Errorf(
			"sse/redis: event for %q is %d bytes, exceeding MaxEventBytes %d; dropped",
			b.channel(topic), len(data), b.maxEventBytes,
		))
		return nil, false
	}
	return data, true
}

func (b *Broadcaster) publishData(ctx context.Context, channel string, data []byte) {
	if b.publishTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, b.publishTimeout)
		defer cancel()
	}
	if err := b.client.Publish(ctx, channel, data).Err(); err != nil {
		b.incPublishErrors()
		b.report(fmt.Errorf("sse/redis: publish to %q: %w", channel, err))
		return
	}
	b.incPublished()
}

func (b *Broadcaster) run(pubsub *redis.PubSub) {
	defer close(b.done)
	ch := pubsub.ChannelWithSubscriptions()
	for {
		select {
		case <-b.ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				b.reportChannelClose()
				return
			}
			switch m := msg.(type) {
			case *redis.Subscription:
				b.observeSubscription(m)
			case *redis.Message:
				b.enqueueMessage(m)
			}
		}
	}
}

// enqueueMessage hands a Pub/Sub message to the local dispatcher. The reader
// never waits for local writes, so subscription confirmations and health
// checks stay responsive while a slow client is being written to.
func (b *Broadcaster) enqueueMessage(msg *redis.Message) {
	if b.dispatch == nil {
		b.handle(msg)
		return
	}
	select {
	case b.dispatch <- msg:
	default:
		b.incDropped()
		b.report(fmt.Errorf("sse/redis: message queue full; message on %q dropped", msg.Channel))
	}
}

func (b *Broadcaster) dispatchMessages() {
	for {
		select {
		case <-b.ctx.Done():
			return
		case msg := <-b.dispatch:
			b.handle(msg)
		}
	}
}

// reportChannelClose reports a Pub/Sub channel that closed while the
// Broadcaster was still open. go-redis reconnects transient failures on its
// own; this path means the PubSub was closed or the subscription was lost for
// good, so remote delivery has stopped until the Broadcaster is recreated.
func (b *Broadcaster) reportChannelClose() {
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if closed {
		return
	}
	b.incChannelCloses()
	b.report(errors.New("sse/redis: pubsub channel closed unexpectedly; remote broadcasts have stopped"))
}

func (b *Broadcaster) handle(msg *redis.Message) {
	// Reject oversized payloads before decoding them so a producer with a
	// larger limit cannot force every instance to allocate the whole message.
	if b.maxEventBytes > 0 && len(msg.Payload) > b.maxEventBytes {
		b.incDropped()
		b.report(fmt.Errorf(
			"sse/redis: message on %q is %d bytes, exceeding MaxEventBytes %d; dropped",
			msg.Channel, len(msg.Payload), b.maxEventBytes,
		))
		return
	}

	var m wireMessage
	if err := json.Unmarshal([]byte(msg.Payload), &m); err != nil {
		b.incDecodeErrors()
		b.report(fmt.Errorf("sse/redis: decode message on %q: %w", msg.Channel, err))
		return
	}
	if m.InstanceID == b.instanceID {
		return
	}
	if msg.Channel != b.channel(m.Topic) {
		b.incDropped()
		b.report(fmt.Errorf(
			"sse/redis: message on %q carries mismatched topic %q; dropped",
			msg.Channel, m.Topic,
		))
		return
	}
	b.incReceived()
	b.deliverLocal(b.ctx, m.Topic, m.Event)
}

// deliverLocal writes to live local subscribers and buffers events for
// connections currently replaying history. Held connections are not in the
// hub, so they are appended here and later flushed by resumeAfterReplay.
func (b *Broadcaster) deliverLocal(ctx context.Context, topic string, event zsse.Event) {
	b.replayMu.RLock()

	// Most broadcasts have no connection catching up, so skip b.mu and the
	// held scan entirely in that case.
	if b.heldCount.Load() > 0 {
		b.mu.Lock()
		for s, buf := range b.held {
			if topic != "" {
				topics := b.connTopics[s]
				if topics == nil {
					continue
				}
				if _, ok := topics[topic]; !ok {
					continue
				}
			}
			if buf.overflow {
				continue
			}
			cost := replayEventCost(event)
			perConnExceeded := b.maxReplayBufferBytesPerConnection > 0 &&
				buf.bytes+cost > b.maxReplayBufferBytesPerConnection
			globalExceeded := b.maxReplayBufferBytes > 0 &&
				b.replayBufferBytes+cost > b.maxReplayBufferBytes
			if perConnExceeded || globalExceeded {
				b.replayBufferBytes -= buf.bytes
				buf.events = nil
				buf.bytes = 0
				buf.overflow = true
				b.incReplayOverflow()
				continue
			}
			buf.events = append(buf.events, heldEvent{topic: topic, event: event})
			buf.bytes += cost
			b.replayBufferBytes += cost
		}
		b.updateReplayBufferGauge()
		b.mu.Unlock()
	}
	b.replayMu.RUnlock()

	// Hub delivery can block on a stalled client for the configured write
	// timeout. It must not hold replayMu, or one slow subscriber would freeze
	// reconnects and later broadcasts for the whole instance.
	if topic == "" {
		b.hub.Broadcast(ctx, event)
	} else {
		b.hub.BroadcastTo(ctx, topic, event)
	}
}

func (b *Broadcaster) incPublished() {
	b.stats.published.Add(1)
	if b.metrics != nil {
		b.metrics.published.Inc()
	}
}

func (b *Broadcaster) incReceived() {
	b.stats.received.Add(1)
	if b.metrics != nil {
		b.metrics.received.Inc()
	}
}

func (b *Broadcaster) incPublishErrors() {
	b.stats.publishErrors.Add(1)
	if b.metrics != nil {
		b.metrics.publishErrors.Inc()
	}
}

func (b *Broadcaster) incDecodeErrors() {
	b.stats.decodeErrors.Add(1)
	if b.metrics != nil {
		b.metrics.decodeErrors.Inc()
	}
}

func (b *Broadcaster) incDropped() {
	b.stats.dropped.Add(1)
	if b.metrics != nil {
		b.metrics.dropped.Inc()
	}
}

func (b *Broadcaster) incChannelCloses() {
	b.stats.channelCloses.Add(1)
	if b.metrics != nil {
		b.metrics.channelCloses.Inc()
	}
}

func (b *Broadcaster) report(err error) {
	if err == nil || b.onError == nil {
		return
	}
	// A panic in a user callback must not kill the subscriber or reconcile
	// goroutine.
	defer func() { _ = recover() }()
	b.onError(err)
}

func newInstanceID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return fmt.Sprintf("sse-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf[:])
}
