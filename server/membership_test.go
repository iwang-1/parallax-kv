package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/iwang-1/parallax-kv/client"
)

// TestMembershipGrowAndReplace adds a fourth node to a live three-node cluster, makes it catch up through
// InstallSnapshot, then removes two original voters. The two survivors from the original three plus the
// newcomer cannot all be needed, so the final writes only succeed if the newcomer really votes.
func TestMembershipGrowAndReplace(t *testing.T) {
	const peerBase, clientBase = 29100, 30100
	dir := t.TempDir()
	peers := map[uint64]string{}
	clientAddrs := map[uint64]string{}
	var addrs []string
	for i := 0; i < 4; i++ {
		id := uint64(i + 1)
		peers[id] = fmt.Sprintf("localhost:%d", peerBase+i)
		clientAddrs[id] = fmt.Sprintf("localhost:%d", clientBase+i)
		addrs = append(addrs, clientAddrs[id])
	}
	servers := map[uint64]*Server{}
	cancels := map[uint64]context.CancelFunc{}
	for id := uint64(1); id <= 4; id++ {
		srv, err := New(Config{
			ID:                 id,
			Peers:              peers,
			Members:            []uint64{1, 2, 3},
			Join:               id == 4,
			ClientAddrs:        clientAddrs,
			DataDir:            fmt.Sprintf("%s/d%d", dir, id),
			ListenPeer:         peers[id],
			ListenClient:       clientAddrs[id],
			TickIntervalMillis: 10,
			HeartbeatTicks:     3,
			ElectionTicks:      15,
			SnapshotEntries:    20,
		})
		if err != nil {
			t.Fatalf("new server %d: %v", id, err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		go func() { _ = srv.Run(ctx) }()
		servers[id], cancels[id] = srv, cancel
	}
	t.Cleanup(func() {
		for _, cancel := range cancels {
			cancel()
		}
		time.Sleep(100 * time.Millisecond)
	})

	c, err := client.Dial(addrs)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, stop := context.WithTimeout(context.Background(), 60*time.Second)
	defer stop()

	for i := 0; i < 100; i++ {
		if _, err := putWithRetry(ctx, c, fmt.Sprintf("k%03d", i), fmt.Sprintf("v%03d", i)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	if err := retryReconfigure(ctx, c, true, 4); err != nil {
		t.Fatalf("add node 4: %v", err)
	}
	waitFor(t, "node 4 to catch up", func() bool {
		return servers[4].appliedIndex.Load() >= servers[1].appliedIndex.Load()-5 && servers[4].installedSnapshots.Load() > 0
	})

	// Remove two original voters, one at a time. Remaining voters: 3 and 4 (plus whoever is left).
	for _, id := range []uint64{1, 2} {
		if err := retryReconfigure(ctx, c, false, id); err != nil {
			t.Fatalf("remove node %d: %v", id, err)
		}
		cancels[id]()
	}
	for i := 100; i < 130; i++ {
		if _, err := putWithRetry(ctx, c, fmt.Sprintf("k%03d", i), fmt.Sprintf("v%03d", i)); err != nil {
			t.Fatalf("put %d with voters {3,4}: %v", i, err)
		}
	}
	for _, i := range []int{0, 57, 99, 100, 129} {
		r, err := c.Get(ctx, fmt.Sprintf("k%03d", i))
		if err != nil || !r.Found || string(r.Value) != fmt.Sprintf("v%03d", i) {
			t.Fatalf("get k%03d = %+v, %v", i, r, err)
		}
	}
}

// retryReconfigure retries refusals that clear on their own (a previous change still committing).
func retryReconfigure(ctx context.Context, c *client.Client, add bool, id uint64) error {
	var err error
	for ctx.Err() == nil {
		if err = c.Reconfigure(ctx, add, id); err == nil {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return err
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
