package e2e

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/iwang-1/parallax-kv/client"
)

// TestMembershipSurvivesCrash grows a real three-process cluster to four, SIGKILLs the new node and restarts
// it, then removes two original voters. The last writes need both remaining voters, so they only succeed if
// the restarted node recovered its voter status from disk.
func TestMembershipSurvivesCrash(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping real-process cluster test in -short mode")
	}
	bin := buildParallaxd(t)
	const peerBase, clientBase = 19100, 20100
	dir := t.TempDir()
	var nodes []*node
	peerMap, clientMap := "", ""
	for i := 0; i < 4; i++ {
		id := uint64(i + 1)
		n := &node{
			id:         id,
			peerAddr:   fmt.Sprintf("localhost:%d", peerBase+i),
			clientAddr: fmt.Sprintf("localhost:%d", clientBase+i),
			dataDir:    filepath.Join(dir, fmt.Sprintf("d%d", id)),
		}
		nodes = append(nodes, n)
		if i > 0 {
			peerMap += ","
			clientMap += ","
		}
		peerMap += fmt.Sprintf("%d=%s", id, n.peerAddr)
		clientMap += fmt.Sprintf("%d=%s", id, n.clientAddr)
	}
	for _, n := range nodes {
		if n.id == 4 {
			startNode(t, bin, n, peerMap, clientMap, "--join")
		} else {
			startNode(t, bin, n, peerMap, clientMap, "--members", "1,2,3")
		}
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.kill()
		}
	})
	findLeader(t, nodes[:3], time.Now().Add(10*time.Second))

	addrs := make([]string, len(nodes))
	for i, n := range nodes {
		addrs[i] = n.clientAddr
	}
	c, err := client.Dial(addrs)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	put := func(prefix string, n int) {
		t.Helper()
		for i := 0; i < n; i++ {
			var err error
			start := time.Now()
			for time.Since(start) < 15*time.Second {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, err = c.Put(ctx, fmt.Sprintf("%s-%02d", prefix, i), []byte("v"))
				cancel()
				if err == nil {
					break
				}
				time.Sleep(100 * time.Millisecond)
			}
			if err != nil {
				dumpLogs(t, nodes)
				t.Fatalf("put %s-%02d: %v", prefix, i, err)
			}
		}
	}
	reconf := func(add bool, id uint64) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := c.Reconfigure(ctx, add, id)
			cancel()
			if err == nil {
				return
			}
			if time.Now().After(deadline) {
				dumpLogs(t, nodes)
				t.Fatalf("reconfigure add=%v node %d: %v", add, id, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	put("A", 20)
	reconf(true, 4)
	put("B", 20)

	nodes[3].kill()
	nodes[3].cmd = nil
	put("C", 10) // voters {1,2,3,4}, quorum 3: still available with node 4 down
	startNode(t, bin, nodes[3], peerMap, clientMap, "--join")

	reconf(false, 1)
	nodes[0].kill()
	nodes[0].cmd = nil
	reconf(false, 2)
	nodes[1].kill()
	nodes[1].cmd = nil
	put("D", 20) // voters {3,4}: needs both
	for _, key := range []string{"A-00", "B-19", "C-09", "D-19"} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		r, err := c.Get(ctx, key)
		cancel()
		if err != nil || !r.Found {
			dumpLogs(t, nodes)
			t.Fatalf("get %s = %+v, %v", key, r, err)
		}
	}
}
