package sim

import (
	"fmt"
	"slices"

	"github.com/iwang-1/parallax-kv/kv"
	"github.com/iwang-1/parallax-kv/raft"
)

// This file holds the core drive loop the simulator runs for each node: constructing the node, ticking it,
// draining Ready batches (persist -> send -> apply -> Advance), and delivering messages.

func (s *Simulator) startNode(ns *nodeState) error {
	initial := append([]uint64(nil), s.peers...)
	if v := s.cfg.InitialVoters; v > 0 {
		initial = initial[:v]
		if ns.id > uint64(v) {
			initial = nil
		}
	}
	cfg := raft.Config{
		ID:                  ns.id,
		Peers:               initial,
		ElectionTicks:       s.cfg.ElectionTicks,
		HeartbeatTicks:      s.cfg.HeartbeatTicks,
		MaxEntriesPerAppend: s.cfg.MaxEntriesPerAppend,
		MaxInflightAppends:  s.cfg.MaxInflightAppends,
		PreVote:             true,
		Rand:                s.rng,
	}
	n, err := s.newNode(cfg, ns.storage)
	if err != nil {
		return err
	}
	ns.node = n
	ns.sm = kv.NewStateMachine()
	ns.applied = 0
	ns.appliedLog = nil

	if snap, err := ns.storage.Snapshot(); err == nil && snap.Metadata.Index > 0 {
		if len(snap.Data) > 0 {
			if err := ns.sm.Restore(snap.Data); err != nil {
				return fmt.Errorf("restore snapshot: %w", err)
			}
		}
		ns.applied = snap.Metadata.Index
	}
	return nil
}

func (s *Simulator) nextSeq() uint64 {
	s.seq++
	return s.seq
}

func (s *Simulator) schedule(after VirtualTime, kind string, node uint64, detail string, action func()) {
	s.queue.push(&event{
		at:     s.now + after,
		seq:    s.nextSeq(),
		kind:   kind,
		node:   node,
		detail: detail,
		action: action,
	})
}

func (s *Simulator) scheduleTick(id uint64, after VirtualTime) {
	s.schedule(after, "tick", id, "", func() {
		ns := s.nodes[id]
		if ns == nil || ns.crashed || ns.node == nil {
			return
		}
		ns.node.Tick()
		s.drain(ns)
		s.scheduleTick(id, s.cfg.TickEvery)
	})
}

func (s *Simulator) step(ns *nodeState, m raft.Message) {
	if ns.crashed || ns.node == nil {
		return
	}
	// Proposals/reads into a non-leader return ErrNotLeader; that is a
	// normal control-flow signal for the client layer, not a fault.
	_ = ns.node.Step(m)
	s.drain(ns)
}

func (s *Simulator) drain(ns *nodeState) {
	if ns.crashed || ns.node == nil {
		return
	}
	for ns.node.HasReady() {
		rd := ns.node.Ready()

		if rd.Snapshot != nil {
			if err := ns.storage.ApplySnapshot(*rd.Snapshot); err != nil {
				s.fail(fmt.Errorf("node %d ApplySnapshot: %w", ns.id, err))
				return
			}
		}
		if len(rd.Entries) > 0 {
			if err := ns.storage.AppendEntries(rd.Entries); err != nil {
				s.fail(fmt.Errorf("node %d AppendEntries: %w", ns.id, err))
				return
			}
		}
		if rd.HardState != nil {
			if err := ns.storage.SetHardState(*rd.HardState); err != nil {
				s.fail(fmt.Errorf("node %d SetHardState: %w", ns.id, err))
				return
			}
		}

		for _, m := range rd.Messages {
			s.sendMessage(ns.id, m)
		}

		if rd.Snapshot != nil {
			if len(rd.Snapshot.Data) > 0 {
				if err := ns.sm.Restore(rd.Snapshot.Data); err != nil {
					s.fail(fmt.Errorf("node %d restore snapshot: %w", ns.id, err))
					return
				}
			}
			if rd.Snapshot.Metadata.Index > ns.applied {
				ns.applied = rd.Snapshot.Metadata.Index
			}
		}
		for _, e := range rd.CommittedEntries {
			s.applyEntry(ns, e)
		}
		for _, rs := range rd.ReadStates {
			s.releaseRead(ns, rs)
		}

		ns.node.Advance(raft.PersistAck{})

		s.maybeCompact(ns)
	}
}

func (s *Simulator) maybeCompact(ns *nodeState) {
	if s.cfg.SnapshotEntries == 0 || ns.crashed || ns.sm == nil {
		return
	}
	snap, err := ns.storage.Snapshot()
	if err != nil {
		s.fail(fmt.Errorf("node %d Snapshot(): %w", ns.id, err))
		return
	}
	base := snap.Metadata.Index
	if ns.applied <= base || ns.applied-base < s.cfg.SnapshotEntries {
		return
	}

	term, err := ns.storage.Term(ns.applied)
	if err != nil {
		// Applied entry not individually available yet (e.g. just covered by a
		// freshly installed snapshot); skip this round.
		return
	}
	data, err := ns.sm.Snapshot()
	if err != nil {
		s.fail(fmt.Errorf("node %d state-machine Snapshot(): %w", ns.id, err))
		return
	}
	newSnap := raft.Snapshot{
		Metadata: raft.SnapshotMetadata{Index: ns.applied, Term: term, Peers: ns.node.ConfAt(ns.applied)},
		Data:     data,
	}
	if err := ns.storage.ApplySnapshot(newSnap); err != nil && err != raft.ErrCompacted {
		s.fail(fmt.Errorf("node %d compaction ApplySnapshot: %w", ns.id, err))
		return
	}
	s.recordControl("compact", ns.id, fmt.Sprintf("index=%d term=%d", ns.applied, term))
}

func (s *Simulator) applyEntry(ns *nodeState, e raft.Entry) {
	if e.Index <= ns.applied {
		return
	}
	ns.applied = e.Index
	ns.appliedLog = append(ns.appliedLog, appliedRec{index: e.Index, term: e.Term, digest: fnv64(e.Data)})

	if e.Type == raft.EntryNormal && len(e.Data) > 0 {
		cmd, err := kv.DecodeCommand(e.Data)
		if err != nil {
			s.fail(fmt.Errorf("node %d decode committed command at %d: %w", ns.id, e.Index, err))
			return
		}
		res := ns.sm.Apply(cmd)
		// Only the leader answers clients; followers apply for state but do not complete client operations.
		s.completeIfLeader(ns, cmd, res)
	}

	if e.Type == raft.EntryConfChange {
		s.checkConfEntry(ns, e)
	}

	s.servePendingReads(ns)
}

// checkConfEntry asserts what the single-server rule promises about committed configuration entries: every
// node applies the same voter set at an index, and consecutive committed configurations differ by one voter.
func (s *Simulator) checkConfEntry(ns *nodeState, e raft.Entry) {
	peers, err := raft.DecodeConf(e.Data)
	if err != nil {
		s.fail(fmt.Errorf("node %d decode configuration at %d: %w", ns.id, e.Index, err))
		return
	}
	slices.Sort(peers)
	if prev, ok := s.confs[e.Index]; ok {
		if !slices.Equal(prev, peers) {
			s.fail(fmt.Errorf("configuration divergence at index %d: %v vs %v", e.Index, prev, peers))
		}
		return
	}
	if s.confs == nil {
		s.confs = make(map[uint64][]uint64)
	}
	var lastIdx uint64
	for i := range s.confs {
		lastIdx = max(lastIdx, i)
	}
	if lastIdx > e.Index {
		s.confs[e.Index] = peers
		return
	}
	if lastIdx > 0 {
		before := s.confs[lastIdx]
		diff := 0
		for _, p := range peers {
			if !slices.Contains(before, p) {
				diff++
			}
		}
		for _, p := range before {
			if !slices.Contains(peers, p) {
				diff++
			}
		}
		if diff != 1 {
			s.fail(fmt.Errorf("configuration at index %d (%v) is not one voter away from %v", e.Index, peers, before))
		}
	}
	s.confs[e.Index] = peers
}

func (s *Simulator) fail(err error) {
	if s.firstErr == nil {
		s.firstErr = s.withReplay(err)
	}
}
