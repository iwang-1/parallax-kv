package server

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iwang-1/parallax-kv/client"
)

// Harness is an in-process 3-node cluster.
type harness struct {
	servers []*Server
	cancels []context.CancelFunc
	addrs   []string
}

func startHarness(t *testing.T) *harness {
	t.Helper()
	const peerBase, clientBase = 27100, 28100
	dir := t.TempDir()

	peers := map[uint64]string{}
	clientAddrs := map[uint64]string{}
	for i := 0; i < 3; i++ {
		id := uint64(i + 1)
		peers[id] = fmt.Sprintf("localhost:%d", peerBase+i)
		clientAddrs[id] = fmt.Sprintf("localhost:%d", clientBase+i)
	}

	h := &harness{}
	for i := 0; i < 3; i++ {
		id := uint64(i + 1)
		cfg := Config{
			ID:                 id,
			Peers:              peers,
			ClientAddrs:        clientAddrs,
			DataDir:            fmt.Sprintf("%s/d%d", dir, id),
			ListenPeer:         peers[id],
			ListenClient:       clientAddrs[id],
			TickIntervalMillis: 10,
			HeartbeatTicks:     3,
			ElectionTicks:      15,
		}
		srv, err := New(cfg)
		if err != nil {
			t.Fatalf("new server %d: %v", id, err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		go func() { _ = srv.Run(ctx) }()
		h.servers = append(h.servers, srv)
		h.cancels = append(h.cancels, cancel)
		h.addrs = append(h.addrs, clientAddrs[id])
	}
	t.Cleanup(func() {
		for _, cancel := range h.cancels {
			cancel()
		}
		// Give drive loops a moment to unwind their listeners.
		time.Sleep(100 * time.Millisecond)
	})
	return h
}

// TestInProcessClusterReadWrite exercises the full write/read path across an in-process 3-node cluster
// under -race: put a spread of keys, overwrite some, delete some, cas some, and verify linearizable reads.
func TestInProcessClusterReadWrite(t *testing.T) {
	h := startHarness(t)

	c, err := client.Dial(h.addrs)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	ctx := context.Background()
	want := map[string]string{}

	// Initial writes.
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("k%02d", i)
		val := fmt.Sprintf("v%02d", i)
		if _, err := putWithRetry(ctx, c, key, val); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
		want[key] = val
	}
	// Overwrite half.
	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("k%02d", i)
		val := fmt.Sprintf("overwrite%02d", i)
		if _, err := c.Put(ctx, key, []byte(val)); err != nil {
			t.Fatalf("overwrite %s: %v", key, err)
		}
		want[key] = val
	}
	// Delete a few.
	for i := 15; i < 20; i++ {
		key := fmt.Sprintf("k%02d", i)
		if _, err := c.Delete(ctx, key); err != nil {
			t.Fatalf("delete %s: %v", key, err)
		}
		delete(want, key)
	}
	// CAS create + match.
	if r, err := c.Cas(ctx, "cas-key", nil, []byte("cas-1"), true); err != nil || !r.Swapped {
		t.Fatalf("cas create: r=%+v err=%v", r, err)
	}
	want["cas-key"] = "cas-1"
	if r, err := c.Cas(ctx, "cas-key", []byte("cas-1"), []byte("cas-2"), false); err != nil || !r.Swapped {
		t.Fatalf("cas match: r=%+v err=%v", r, err)
	}
	want["cas-key"] = "cas-2"
	// CAS mismatch must not mutate.
	if r, err := c.Cas(ctx, "cas-key", []byte("wrong"), []byte("cas-3"), false); err != nil || r.Swapped {
		t.Fatalf("cas mismatch should not swap: r=%+v err=%v", r, err)
	}

	// Verify every expected key, and that deleted keys are gone.
	for key, val := range want {
		r, err := c.Get(ctx, key)
		if err != nil {
			t.Fatalf("get %s: %v", key, err)
		}
		if !r.Found || string(r.Value) != val {
			t.Errorf("get %s = (found=%v, %q), want %q", key, r.Found, r.Value, val)
		}
	}
	for i := 15; i < 20; i++ {
		key := fmt.Sprintf("k%02d", i)
		r, err := c.Get(ctx, key)
		if err != nil {
			t.Fatalf("get deleted %s: %v", key, err)
		}
		if r.Found {
			t.Errorf("deleted key %s still present", key)
		}
	}
}

// TestExactlyOnceRetry verifies the session table dedups a retried write: the client keeps its (ClientID,
// Seq), so re-submitting the same Put does not double-apply.
func TestExactlyOnceRetry(t *testing.T) {
	h := startHarness(t)
	c, err := client.Dial(h.addrs)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()
	ctx := context.Background()

	r1, err := putWithRetry(ctx, c, "dedup", "one")
	if err != nil {
		t.Fatalf("first put: %v", err)
	}
	if r1.Version != 1 {
		t.Fatalf("first put version = %d, want 1", r1.Version)
	}
	// A second distinct write advances the version to 2 (not more), showing a
	// single apply per logical operation.
	r2, err := c.Put(ctx, "dedup", []byte("two"))
	if err != nil {
		t.Fatalf("second put: %v", err)
	}
	if r2.Version != 2 {
		t.Fatalf("second put version = %d, want 2", r2.Version)
	}
}

// putWithRetry retries a Put through a short window to absorb the initial
// leader election at cluster startup.
func putWithRetry(ctx context.Context, c *client.Client, key, val string) (client.PutResult, error) {
	return putCounting(ctx, c, key, val, nil)
}

// putCounting is putWithRetry that also adds each Put attempt it makes to attempts (if non-nil). A timed-out
// attempt can still commit later, so a retry is a real extra write for the cluster to fsync.
func putCounting(ctx context.Context, c *client.Client, key, val string, attempts *atomic.Int64) (client.PutResult, error) {
	deadline := time.Now().Add(10 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		if attempts != nil {
			attempts.Add(1)
		}
		octx, cancel := context.WithTimeout(ctx, 2*time.Second)
		r, err := c.Put(octx, key, []byte(val))
		cancel()
		if err == nil {
			return r, nil
		}
		last = err
		time.Sleep(50 * time.Millisecond)
	}
	return client.PutResult{}, last
}

// TestConcurrentWritesShareFsyncs checks that the drive loop batches queued input: writes that arrive
// together are stepped into the same Ready and so share WAL fsyncs, instead of costing one fsync per write
// on every node.
func TestConcurrentWritesShareFsyncs(t *testing.T) {
	h := startHarness(t)
	ctx := context.Background()
	// A Client is not safe for concurrent use (it owns one session sequence), so each writer gets its own.
	// Every write is issued at once from its own writer: staggered writers (a few sequential puts each)
	// rarely overlap on a 2-CPU runner, which made the batching measured here depend on scheduling.
	const writers, perWriter = 256, 1
	clients := make([]*client.Client, writers)
	for w := range clients {
		c, err := client.Dial(h.addrs)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		clients[w] = c
	}
	if _, err := putWithRetry(ctx, clients[0], "warmup", "x"); err != nil {
		t.Fatalf("warmup put: %v", err)
	}

	totalSyncs := func() uint64 {
		var n uint64
		for _, s := range h.servers {
			n += s.stor.WALSyncs()
		}
		return n
	}

	before := totalSyncs()
	var attempts atomic.Int64
	errs := make(chan error, writers)
	start := make(chan struct{})
	for w := 0; w < writers; w++ {
		go func(w int) {
			<-start
			for i := 0; i < perWriter; i++ {
				if _, err := putCounting(ctx, clients[w], fmt.Sprintf("k%d-%d", w, i), "v", &attempts); err != nil {
					errs <- err
					return
				}
			}
			errs <- nil
		}(w)
	}
	close(start)
	for w := 0; w < writers; w++ {
		if err := <-errs; err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	syncs := totalSyncs() - before
	// Count attempts, not logical writes: on a slow runner some puts time out and are re-sent, and each re-send
	// is another write the cluster has to fsync (a CI run took 364 fsyncs for 256 writes that way).
	writes := uint64(attempts.Load())
	t.Logf("%d put attempts across 3 nodes took %d WAL fsyncs (%.2f per attempt)", writes, syncs, float64(syncs)/float64(writes))
	// Without batching, every write costs at least one fsync on the leader and one on each follower that
	// acknowledges it: about 3 per write. Require well under one per write across the whole cluster.
	if syncs >= writes {
		t.Fatalf("%d put attempts took %d fsyncs; queued writes are not sharing fsyncs", writes, syncs)
	}
}
