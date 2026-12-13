//go:build integration

package sse

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	zsse "go.zerohttp.dev/zerohttp/v2/sse"

	"github.com/redis/go-redis/v9"
)

// The integration suite needs real Redis servers:
//
//	REDIS_ADDR         address of a standalone Redis server
//	REDIS_CLUSTER_ADDR comma-separated addresses of Redis Cluster nodes
//
// Run it with:
//
//	REDIS_ADDR=127.0.0.1:6379 REDIS_CLUSTER_ADDR=127.0.0.1:7000 \
//	  go test -tags=integration -race -count=1 ./...
//
// Without the variables the tests skip. The CI integration job starts both
// servers and sets the variables.

func integrationAddr(t *testing.T, env string) string {
	t.Helper()
	addr := os.Getenv(env)
	if addr == "" {
		t.Skipf("set %s to run Redis integration tests", env)
	}
	return addr
}

func integrationClusterAddrs(t *testing.T) []string {
	t.Helper()
	raw := integrationAddr(t, "REDIS_CLUSTER_ADDR")
	var addrs []string
	for _, addr := range strings.Split(raw, ",") {
		if addr = strings.TrimSpace(addr); addr != "" {
			addrs = append(addrs, addr)
		}
	}
	if len(addrs) == 0 {
		t.Fatalf("REDIS_CLUSTER_ADDR = %q contains no addresses", raw)
	}
	return addrs
}

func newIntegrationClient(t *testing.T) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: integrationAddr(t, "REDIS_ADDR")})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func newIntegrationClusterClient(t *testing.T) *redis.ClusterClient {
	t.Helper()
	client := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: integrationClusterAddrs(t),
	})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func integrationKey(name string) string {
	return fmt.Sprintf("zerohttp-contrib-it:%s:%d", name, time.Now().UnixNano())
}

func newIntegrationBroadcaster(t *testing.T, client Client, instanceID, prefix string) *Broadcaster {
	t.Helper()
	b := New(client, Config{
		ChannelPrefix: prefix,
		InstanceID:    instanceID,
	})
	t.Cleanup(func() { _ = b.Close() })
	return b
}

// publishUntilDelivered republishes topic events until rec receives marker.
// Repeating covers subscription propagation and reconnection windows without
// relying on Redis delivery timing.
func publishUntilDelivered(t *testing.T, pub *Broadcaster, sub *Broadcaster, rec *syncRecorder, topic, marker string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		pub.BroadcastTo(context.Background(), topic, zsse.Event{
			Name: topic,
			Data: []byte(marker),
		})
		if strings.Contains(rec.BodyString(), marker) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %q on topic %q", marker, topic)
}

// storeUntilID retries Store until the cluster routes the XADD to a writable
// master. During failover the slot map can briefly point at a dead node.
func storeUntilID(t *testing.T, r *Replayer, marker string) zsse.Event {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		stored := r.Store(zsse.Event{Name: "news", Data: []byte(marker)})
		if stored.ID != "" {
			return stored
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("Store did not return an ID for %q", marker)
	return zsse.Event{}
}

func TestIntegration_BroadcasterSingleNode(t *testing.T) {
	clientA := newIntegrationClient(t)
	clientB := newIntegrationClient(t)
	prefix := integrationKey("broadcaster") + ":"

	a := newIntegrationBroadcaster(t, clientA, "a", prefix)
	b := newIntegrationBroadcaster(t, clientB, "b", prefix)

	conn, rec := newTestConnection(t)
	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "news")

	publishUntilDelivered(t, a, b, rec, "news", "single-node")

	if got := a.Stats().Published; got == 0 {
		t.Fatal("publisher recorded no published events")
	}
	if got := b.Stats().Received; got == 0 {
		t.Fatal("subscriber recorded no received events")
	}
}

func TestIntegration_BroadcasterReconnect(t *testing.T) {
	clientA := newIntegrationClient(t)
	clientB := newIntegrationClient(t)
	prefix := integrationKey("reconnect") + ":"

	a := newIntegrationBroadcaster(t, clientA, "a", prefix)
	b := newIntegrationBroadcaster(t, clientB, "b", prefix)

	conn, rec := newTestConnection(t)
	b.Register(context.Background(), conn)
	b.Subscribe(context.Background(), conn, "news")

	publishUntilDelivered(t, a, b, rec, "news", "before-reconnect")

	// Kill every Pub/Sub connection on the server. go-redis must reconnect and
	// resubscribe the broadcasters on its own.
	killed, err := clientA.Do(context.Background(), "CLIENT", "KILL", "TYPE", "pubsub").Int64()
	if err != nil {
		t.Fatalf("CLIENT KILL TYPE pubsub: %v", err)
	}
	if killed == 0 {
		t.Fatal("no Pub/Sub connections were killed")
	}

	publishUntilDelivered(t, a, b, rec, "news", "after-reconnect")
}

func TestIntegration_Replayer(t *testing.T) {
	client := newIntegrationClient(t)
	key := integrationKey("events")
	t.Cleanup(func() { _ = client.Del(context.Background(), key).Err() })

	news := NewReplayer(client, ReplayerConfig{StreamKey: key, Topic: "news", MaxLen: 100})
	sports := NewReplayer(client, ReplayerConfig{StreamKey: key, Topic: "sports", MaxLen: 100})
	all := NewReplayer(client, ReplayerConfig{StreamKey: key, MaxLen: 100})

	first := news.Store(zsse.Event{Name: "news", Data: []byte("n1")})
	if first.ID == "" {
		t.Fatal("Store did not return a stream ID")
	}
	sports.Store(zsse.Event{Name: "sports", Data: []byte("s1")})

	if count, err := news.Replay("", func(zsse.Event) error { return nil }); err != nil {
		t.Fatalf("news Replay: %v", err)
	} else if count != 1 {
		t.Fatalf("news replay count = %d, want 1", count)
	}
	if count, err := all.Replay("", func(zsse.Event) error { return nil }); err != nil {
		t.Fatalf("unscoped Replay: %v", err)
	} else if count != 2 {
		t.Fatalf("unscoped replay count = %d, want 2", count)
	}

	// Kill the connection used by the replayer and confirm it recovers.
	id, err := client.ClientID(context.Background()).Result()
	if err != nil {
		t.Fatalf("CLIENT ID: %v", err)
	}
	_ = client.Do(context.Background(), "CLIENT", "KILL", "ID", id).Err()

	var stored zsse.Event
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		stored = news.Store(zsse.Event{Name: "news", Data: []byte("n2")})
		if stored.ID != "" {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if stored.ID == "" {
		t.Fatal("Store did not recover after the connection was killed")
	}

	var replayed []string
	count, err := news.Replay(first.ID, func(event zsse.Event) error {
		replayed = append(replayed, string(event.Data))
		return nil
	})
	if err != nil {
		t.Fatalf("Replay after reconnect: %v", err)
	}
	if count != 1 || strings.Join(replayed, ",") != "n2" {
		t.Fatalf("replayed %d events %v after %q, want [n2]", count, replayed, first.ID)
	}
}

func TestIntegration_ReplayerMaxLenApprox(t *testing.T) {
	client := newIntegrationClient(t)
	key := integrationKey("maxlen")
	t.Cleanup(func() { _ = client.Del(context.Background(), key).Err() })

	r := NewReplayer(client, ReplayerConfig{StreamKey: key, MaxLen: 10})
	for range 500 {
		r.Store(zsse.Event{Data: []byte("x")})
	}

	length, err := client.XLen(context.Background(), key).Result()
	if err != nil {
		t.Fatalf("XLEN: %v", err)
	}
	if length >= 500 {
		t.Fatalf("approximate MAXLEN did not trim the stream: length = %d", length)
	}
	if got := r.Stats().Stored; got != 500 {
		t.Fatalf("Stored = %d, want 500", got)
	}
}

func TestIntegration_BroadcasterCluster(t *testing.T) {
	clientA := newIntegrationClusterClient(t)
	clientB := newIntegrationClusterClient(t)
	prefix := integrationKey("cluster") + ":"

	a := newIntegrationBroadcaster(t, clientA, "a", prefix)
	b := newIntegrationBroadcaster(t, clientB, "b", prefix)

	topicConn, topicRec := newTestConnection(t)
	b.Register(context.Background(), topicConn)
	b.Subscribe(context.Background(), topicConn, "news")
	publishUntilDelivered(t, a, b, topicRec, "news", "cluster-topic")

	globalConn, globalRec := newTestConnection(t)
	b.Register(context.Background(), globalConn)

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		a.Broadcast(context.Background(), zsse.Event{
			Name: "global",
			Data: []byte("cluster-global"),
		})
		if strings.Contains(globalRec.BodyString(), "cluster-global") {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("timed out waiting for a global broadcast through Redis Cluster")
}

func TestIntegration_ReplayerCluster(t *testing.T) {
	client := newIntegrationClusterClient(t)
	key := integrationKey("cluster-events")
	t.Cleanup(func() { _ = client.Del(context.Background(), key).Err() })

	r := NewReplayer(client, ReplayerConfig{StreamKey: key, Topic: "news"})
	stored := r.Store(zsse.Event{Name: "news", Data: []byte("cluster-replay")})
	if stored.ID == "" {
		t.Fatal("Store did not return a stream ID from Redis Cluster")
	}

	var replayed []string
	count, err := r.Replay("", func(event zsse.Event) error {
		replayed = append(replayed, string(event.Data))
		return nil
	})
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if count != 1 || strings.Join(replayed, ",") != "cluster-replay" {
		t.Fatalf("replayed %d events %v, want [cluster-replay]", count, replayed)
	}
}

func TestIntegration_ReplayerGap(t *testing.T) {
	client := newIntegrationClusterClient(t)

	t.Run("xdel", func(t *testing.T) {
		key := integrationKey("cluster-gap-xdel")
		t.Cleanup(func() { _ = client.Del(context.Background(), key).Err() })
		r := NewReplayer(client, ReplayerConfig{StreamKey: key, MaxLen: -1})
		first := storeUntilID(t, r, "one")
		second := storeUntilID(t, r, "two")
		storeUntilID(t, r, "three")

		if err := client.XDel(context.Background(), key, second.ID).Err(); err != nil {
			t.Fatalf("XDEL: %v", err)
		}
		info, err := client.XInfoStream(context.Background(), key).Result()
		if err != nil {
			t.Fatalf("XINFO STREAM: %v", err)
		}
		if info.MaxDeletedEntryID == "" {
			t.Skip("server does not report max-deleted-entry-id")
		}

		var replayed int
		_, err = r.Replay(first.ID, func(zsse.Event) error {
			replayed++
			return nil
		})
		if err == nil {
			t.Fatalf("Replay replayed %d events across a deleted gap, want an error", replayed)
		}
		if !strings.Contains(err.Error(), "no longer retained") {
			t.Fatalf("Replay error = %v, want retained-history gap", err)
		}
	})

	t.Run("xtrim", func(t *testing.T) {
		key := integrationKey("cluster-gap-xtrim")
		t.Cleanup(func() { _ = client.Del(context.Background(), key).Err() })
		r := NewReplayer(client, ReplayerConfig{StreamKey: key, MaxLen: -1})
		first := storeUntilID(t, r, "one")
		storeUntilID(t, r, "two")
		storeUntilID(t, r, "three")

		// Keep only the newest entry so the first two are trimmed.
		if err := client.XTrimMaxLen(context.Background(), key, 1).Err(); err != nil {
			t.Fatalf("XTRIM: %v", err)
		}
		info, err := client.XInfoStream(context.Background(), key).Result()
		if err != nil {
			t.Fatalf("XINFO STREAM: %v", err)
		}
		if info.EntriesAdded == 0 {
			t.Skip("server does not report entries-added")
		}

		var replayed int
		_, err = r.Replay(first.ID, func(zsse.Event) error {
			replayed++
			return nil
		})
		if err == nil {
			t.Fatalf("Replay replayed %d events across a trimmed gap, want an error", replayed)
		}
		if !strings.Contains(err.Error(), "no longer retained") {
			t.Fatalf("Replay error = %v, want retained-history gap", err)
		}
	})
}

type clusterNodeInfo struct {
	id       string
	addr     string
	flags    string
	masterID string
}

func clusterTopology(t *testing.T, client *redis.ClusterClient) []clusterNodeInfo {
	t.Helper()
	raw, err := client.ClusterNodes(context.Background()).Result()
	if err != nil {
		t.Fatalf("CLUSTER NODES: %v", err)
	}

	var nodes []clusterNodeInfo
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 8 {
			t.Fatalf("unexpected CLUSTER NODES line: %q", line)
		}
		addr := fields[1]
		if i := strings.IndexByte(addr, '@'); i >= 0 {
			addr = addr[:i]
		}
		if i := strings.IndexByte(addr, ','); i >= 0 {
			addr = addr[:i]
		}
		nodes = append(nodes, clusterNodeInfo{
			id:       fields[0],
			addr:     addr,
			flags:    fields[2],
			masterID: fields[3],
		})
	}
	return nodes
}

func replicaLinkUp(addr string) bool {
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer func() { _ = client.Close() }()
	info, err := client.Info(context.Background(), "replication").Result()
	return err == nil && strings.Contains(info, "master_link_status:up")
}

// TestIntegration_ClusterMultiNode exercises a cluster with at least three
// masters. With REDIS_CLUSTER_FAILOVER=1 and replicas present, it also shuts
// down a master and verifies that the promoted replica takes over stream and
// Pub/Sub delivery. The CI integration job starts a three-shard, three-replica
// cluster and enables the failover check.
func TestIntegration_ClusterMultiNode(t *testing.T) {
	client := newIntegrationClusterClient(t)
	nodes := clusterTopology(t, client)

	var masters, replicas []clusterNodeInfo
	for _, node := range nodes {
		switch {
		case strings.Contains(node.flags, "master"):
			masters = append(masters, node)
		case strings.Contains(node.flags, "slave"):
			replicas = append(replicas, node)
		}
	}
	if len(masters) < 3 {
		t.Skipf("cluster has %d masters; multi-node test needs at least 3", len(masters))
	}

	slots, err := client.ClusterSlots(context.Background()).Result()
	if err != nil {
		t.Fatalf("CLUSTER SLOTS: %v", err)
	}
	if len(slots) < 3 {
		t.Fatalf("cluster exposes %d slot ranges, want at least 3 shards", len(slots))
	}

	key := integrationKey("cluster-paging")
	t.Cleanup(func() { _ = client.Del(context.Background(), key).Err() })
	r := NewReplayer(client, ReplayerConfig{StreamKey: key, MaxLen: -1})
	total := replayPageSize*2 + 17
	for range total {
		if stored := r.Store(zsse.Event{Data: []byte("x")}); stored.ID == "" {
			t.Fatal("Store did not return a stream ID")
		}
	}
	count, err := r.Replay("", func(zsse.Event) error { return nil })
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if count != total {
		t.Fatalf("Replay count = %d, want %d across cluster nodes", count, total)
	}

	if os.Getenv("REDIS_CLUSTER_FAILOVER") != "1" {
		t.Log("REDIS_CLUSTER_FAILOVER is not set; skipping failover check")
		return
	}
	if len(replicas) == 0 {
		t.Skip("cluster has no replicas; skipping failover check")
	}

	// Shut down a master that has a synchronized replica. The replica should be
	// promoted after the cluster node timeout. With a single seed address, keep
	// that seed alive so newly created cluster clients can bootstrap.
	seeds := integrationClusterAddrs(t)
	var replica clusterNodeInfo
	var master *clusterNodeInfo
	waitFor(t, 30*time.Second, func() bool {
		for _, candidate := range replicas {
			if !replicaLinkUp(candidate.addr) {
				continue
			}
			for i := range masters {
				if masters[i].id != candidate.masterID {
					continue
				}
				if len(seeds) == 1 && masters[i].addr == seeds[0] {
					continue
				}
				replica = candidate
				master = &masters[i]
				return true
			}
		}
		return false
	}, "a synchronized replica with a non-seed master to fail over")
	if master == nil {
		t.Skip("no synchronized replica with a non-seed master to fail over")
	}

	masterClient := redis.NewClient(&redis.Options{Addr: master.addr})
	t.Cleanup(func() { _ = masterClient.Close() })
	replicaClient := redis.NewClient(&redis.Options{Addr: replica.addr})
	t.Cleanup(func() { _ = replicaClient.Close() })

	t.Logf("shutting down master %s; waiting for replica %s to promote", master.addr, replica.addr)
	if err := replicaClient.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("replica %s is not reachable: %v", replica.addr, err)
	}
	if err := masterClient.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("master %s is not reachable: %v", master.addr, err)
	}

	// Create the library objects before the failure so the test exercises
	// command-client recovery across a topology change. Pub/Sub connections are
	// not revived after they close; the fresh broadcaster below covers delivery
	// once the cluster has recovered.
	prefix := integrationKey("cluster-failover") + ":"
	pubClient := newIntegrationClusterClient(t)
	subClient := newIntegrationClusterClient(t)
	pub := newIntegrationBroadcaster(t, pubClient, "pub", prefix)
	sub := newIntegrationBroadcaster(t, subClient, "sub", prefix)
	conn, rec := newTestConnection(t)
	sub.Register(context.Background(), conn)
	sub.Subscribe(context.Background(), conn, "news")
	publishUntilDelivered(t, pub, sub, rec, "news", "before-failover")

	streamKey := integrationKey("cluster-failover-events")
	replayClient := newIntegrationClusterClient(t)
	replayer := NewReplayer(replayClient, ReplayerConfig{
		StreamKey: streamKey,
		MaxLen:    -1,
	})
	t.Cleanup(func() { _ = client.Del(context.Background(), streamKey).Err() })
	first := storeUntilID(t, replayer, "before-failover")
	if count, err := replayer.Replay("", func(zsse.Event) error { return nil }); err != nil {
		t.Fatalf("Replay before failover: %v", err)
	} else if count != 1 {
		t.Fatalf("Replay before failover returned %d events, want 1", count)
	}

	// SHUTDOWN does not reply; the connection error is expected.
	_ = masterClient.Do(context.Background(), "SHUTDOWN", "NOSAVE").Err()

	waitFor(t, 5*time.Second, func() bool {
		return masterClient.Ping(context.Background()).Err() != nil
	}, "master to stop after SHUTDOWN")

	promoted := false
	var lastRoleErr error
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		role, err := replicaClient.Do(context.Background(), "ROLE").Slice()
		if err == nil && len(role) > 0 && role[0] == "master" {
			promoted = true
			break
		}
		lastRoleErr = err
		time.Sleep(100 * time.Millisecond)
	}
	if !promoted {
		t.Fatalf("replica %s did not promote after shutting down %s (last ROLE error: %v)",
			replica.addr, master.addr, lastRoleErr)
	}

	waitFor(t, 20*time.Second, func() bool {
		info, err := replicaClient.Do(context.Background(), "CLUSTER", "INFO").Text()
		return err == nil && strings.Contains(info, "cluster_state:ok")
	}, "cluster to recover after failover")

	// Refresh the command clients that existed before the failure so their slot
	// maps point at the promoted replica.
	pubClient.ReloadState(context.Background())
	subClient.ReloadState(context.Background())
	replayClient.ReloadState(context.Background())

	second := storeUntilID(t, replayer, "after-failover")
	if second.ID == first.ID {
		t.Fatalf("Store after failover reused ID %q", first.ID)
	}
	waitFor(t, 30*time.Second, func() bool {
		count, err := replayer.Replay("", func(zsse.Event) error { return nil })
		return err == nil && count >= 1
	}, "existing replayer to recover after failover")

	// A broadcaster created after recovery must also work.
	freshPrefix := integrationKey("cluster-failover-fresh") + ":"
	freshPub := newIntegrationBroadcaster(t, newIntegrationClusterClient(t), "fresh-pub", freshPrefix)
	freshSub := newIntegrationBroadcaster(t, newIntegrationClusterClient(t), "fresh-sub", freshPrefix)
	freshConn, freshRec := newTestConnection(t)
	freshSub.Register(context.Background(), freshConn)
	freshSub.Subscribe(context.Background(), freshConn, "news")
	publishUntilDelivered(t, freshPub, freshSub, freshRec, "news", "after-failover-fresh")
}
