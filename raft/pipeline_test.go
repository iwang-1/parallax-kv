package raft

import (
	"fmt"
	"slices"
	"testing"
)

func pipelineCluster(t *testing.T, window, batch int) *network {
	t.Helper()
	nw := bootstrapLeader(t)
	lead := nw.peers[1]
	lead.cfg.MaxEntriesPerAppend = batch
	lead.cfg.MaxInflightAppends = window
	return nw
}

func proposeBatch(t *testing.T, lead *raft, n int) {
	t.Helper()
	entries := make([]Entry, n)
	for i := range entries {
		entries[i].Data = []byte(fmt.Sprintf("item-%d", i))
	}
	if err := lead.Step(Message{Type: MsgPropose, Entries: entries}); err != nil {
		t.Fatal(err)
	}
}

// Hold back every ACK. Speculation is bounded by the window, cannot affect
// the commit index, and must not retransmit outstanding data on each proposal.
func TestPipelineBurst(t *testing.T) {
	nw := pipelineCluster(t, 4, 64)
	lead := nw.peers[1]
	for i := 0; i < 256; i++ {
		proposeBatch(t, lead, 1)
	}
	count := 0
	for _, m := range lead.msgs {
		if m.To == 2 && len(m.Entries) > 0 {
			count += len(m.Entries)
			if m.LogIndex != uint64(count) || len(m.Entries) != 1 {
				t.Fatalf("non-contiguous speculative send: %+v", m)
			}
		}
	}
	if count != 4 || lead.prs[2].Match != 1 || lead.raftLog.committed != 1 {
		t.Fatalf("before ACK: sent=%d progress=%+v commit=%d", count, lead.prs[2], lead.raftLog.committed)
	}
	nw.deliverAll()
	for id, r := range nw.peers {
		if r.raftLog.committed != 257 {
			t.Fatalf("node %d committed %d, want 257", id, r.raftLog.committed)
		}
	}
}

func TestPipelineCumulativeAck(t *testing.T) {
	nw := pipelineCluster(t, 3, 2)
	lead := nw.peers[1]
	proposeBatch(t, lead, 12)
	lead.drainMsgs()
	pr := lead.prs[2]
	if !slices.Equal(pr.inflight, []uint64{3, 5, 7}) {
		t.Fatal(pr)
	}
	lead.handleAppendResp(Message{From: 2, LogIndex: 5})
	if lead.raftLog.committed != 5 || !slices.Equal(pr.inflight, []uint64{7, 9, 11}) {
		t.Fatalf("ACK did not release and refill two slots: %+v", pr)
	}
	lead.drainMsgs()
	lead.handleAppendResp(Message{From: 2, LogIndex: 3})
	lead.handleAppendResp(Message{From: 2, LogIndex: 5})
	lead.handleAppendResp(Message{From: 2, LogIndex: 5, Reject: true, RejectHint: 0})
	if len(lead.msgs) != 0 || pr.Match != 5 || !slices.Equal(pr.inflight, []uint64{7, 9, 11}) {
		t.Fatalf("stale response changed progress: %+v", pr)
	}
	lead.handleAppendResp(Message{From: 2, LogIndex: 9, Reject: true, RejectHint: 0})
	if pr.Next != 6 || len(lead.msgs) == 0 || lead.msgs[0].LogIndex != 5 {
		t.Fatalf("backtrack did not respect confirmed prefix: %+v", pr)
	}
}

func TestPipelineRecoversIdleWindow(t *testing.T) {
	for _, mode := range []string{"all-data-lost", "all-acks-lost", "gap", "reordered"} {
		t.Run(mode, func(t *testing.T) {
			nw := pipelineCluster(t, 4, 2)
			lead, follower := nw.peers[1], nw.peers[2]
			nw.isolate(3)
			proposeBatch(t, lead, 8)
			msgs := lead.drainMsgs()
			if mode == "reordered" {
				slices.Reverse(msgs)
			}
			for _, m := range msgs {
				if m.To != 2 || mode == "all-data-lost" || (mode == "gap" && m.LogIndex == 3) {
					continue
				}
				if err := follower.Step(m); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "all-acks-lost" {
				follower.drainMsgs()
			}
			nw.deliverAll()
			lead.tick()
			nw.deliverAll()
			if lead.prs[2].Match != 9 || follower.raftLog.committed != 9 || len(lead.prs[2].inflight) != 0 {
				t.Fatalf("stuck after heartbeat: progress=%+v commit=%d", lead.prs[2], follower.raftLog.committed)
			}
		})
	}
}

// A leader may compact past every batch in the window while disconnected.
// A lost snapshot is retried on contact and the suffix follows its ACK.
func TestPipelineSnapshotRetry(t *testing.T) {
	nw := pipelineCluster(t, 2, 2)
	lead := nw.peers[1]
	nw.isolate(3)
	proposeBatch(t, lead, 12)
	nw.deliverAll()
	if lead.raftLog.committed != 13 {
		t.Fatal("healthy follower did not keep up")
	}
	snap := Snapshot{Metadata: SnapshotMetadata{Index: 13, Term: lead.Term}}
	if err := lead.raftLog.storage.ApplySnapshot(snap); err != nil {
		t.Fatal(err)
	}
	lead.raftLog.stableTo(13, lead.Term)
	lead.handleHeartbeatResp(Message{From: 3})
	dropped := lead.drainMsgs()
	if len(dropped) != 1 || dropped[0].Type != MsgInstallSnapshot {
		t.Fatalf("expected recovery snapshot: %+v", dropped)
	}
	proposeBatch(t, lead, 8)
	nw.deliverAll()
	lead.handleAppendResp(Message{From: 3, Reject: true, LogIndex: 3, RejectHint: 1})
	if lead.prs[3].pendingSnapshot != 13 || len(lead.msgs) != 0 {
		t.Fatal("stale rejection displaced the pending snapshot")
	}
	nw.recover(3)
	lead.tick()
	nw.deliverAll()
	if lead.prs[3].pendingSnapshot != 0 || lead.prs[3].Match != 21 || nw.peers[3].raftLog.committed != 21 {
		t.Fatalf("snapshot did not resume replication: %+v", lead.prs[3])
	}
}

// Measure protocol round trips independently of CPU speed, disk and gRPC.
// Commit a backlog through node 2, then let node 3 catch up on an ordered link.
// Each round delivers the entire current window before returning any ACKs.
func TestPipelineCatchUpRounds(t *testing.T) {
	const backlog, batch = 4096, 64
	for _, window := range []int{1, 2, 4, 8, 16} {
		nw := pipelineCluster(t, window, batch)
		lead, follower := nw.peers[1], nw.peers[3]
		// Start with one known shared prefix, then withhold the broadcast
		// to node 3 until the backlog has committed through node 2.
		proposeBatch(t, lead, backlog)
		nw.isolate(3)
		nw.deliverAll()
		if lead.raftLog.committed != backlog+1 || follower.raftLog.lastIndex() != 1 {
			t.Fatal("bad backlog fixture")
		}
		// Recover the lost initial window via the normal empty-prefix probe.
		lead.handleHeartbeatResp(Message{From: 3})
		for _, m := range lead.drainMsgs() {
			if len(m.Entries) != 0 {
				t.Fatal("expected a metadata-only probe")
			}
			follower.Step(m)
		}
		for _, ack := range follower.drainMsgs() {
			lead.Step(ack)
		}
		rounds, entries := 0, 0
		for lead.prs[3].Match < backlog+1 {
			out := lead.drainMsgs()
			if len(out) == 0 || len(out) > window || rounds > backlog {
				t.Fatalf("window=%d: stalled or overfull, %d messages", window, len(out))
			}
			rounds++
			for _, m := range out {
				if m.To != 3 || len(m.Entries) != batch || m.LogIndex != uint64(entries+1) {
					t.Fatalf("unexpected batch after %d entries: to=%d size=%d prev=%d", entries, m.To, len(m.Entries), m.LogIndex)
				}
				entries += len(m.Entries)
				follower.Step(m)
			}
			for _, ack := range follower.drainMsgs() {
				lead.Step(ack)
			}
		}
		if entries != backlog || rounds != backlog/(window*batch) || follower.raftLog.committed != backlog+1 {
			t.Fatalf("window=%d rounds=%d entries=%d committed=%d", window, rounds, entries, follower.raftLog.committed)
		}
		t.Logf("window=%2d batch=%d entries=%d data_rounds=%d", window, batch, entries, rounds)
	}
}
