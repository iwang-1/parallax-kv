package server

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/iwang-1/parallax-kv/kv"
	"github.com/iwang-1/parallax-kv/raft"
)

func (s *Server) driveLoop(ctx context.Context) error {
	ticker := time.NewTicker(time.Duration(s.cfg.TickIntervalMillis) * time.Millisecond)
	defer ticker.Stop()

	recv := s.tr.Recv()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.node.Tick()
			if err := s.drain(); err != nil {
				return err
			}
		case m, ok := <-recv:
			if !ok {
				return nil
			}
			_ = s.node.Step(m)
			if !s.absorbQueued(recv) {
				return nil
			}
			if err := s.drain(); err != nil {
				return err
			}
		case req := <-s.reqCh:
			s.queueRequest(req)
			if !s.absorbQueued(recv) {
				return nil
			}
			if err := s.drain(); err != nil {
				return err
			}
		}
	}
}

const maxAbsorb = 256

func (s *Server) absorbQueued(recv <-chan raft.Message) bool {
	defer s.flushProposals()
	for i := 0; i < maxAbsorb; i++ {
		select {
		case req := <-s.reqCh:
			s.queueRequest(req)
		case m, ok := <-recv:
			if !ok {
				return false
			}
			s.flushProposals()
			_ = s.node.Step(m)
		default:
			return true
		}
	}
	return true
}

func (s *Server) queueRequest(req *request) {
	if req.kind == reqPropose {
		s.pendingProposals = append(s.pendingProposals, req)
		return
	}
	s.flushProposals()
	s.handleRequest(req)
}

func (s *Server) flushProposals() {
	if len(s.pendingProposals) == 0 {
		return
	}
	reqs := s.pendingProposals
	s.pendingProposals = s.pendingProposals[:0]
	entries := make([]raft.Entry, len(reqs))
	for i, req := range reqs {
		entries[i] = raft.Entry{Type: raft.EntryNormal, Data: kv.EncodeCommand(req.cmd)}
	}
	if err := s.node.Step(raft.Message{Type: raft.MsgPropose, Entries: entries}); err != nil {
		lead := s.node.Leader()
		for _, req := range reqs {
			req.resp <- opResult{notLeader: true, leaderID: lead}
		}
		return
	}
	for _, req := range reqs {
		s.writeWaiters[clientKey{req.cmd.ClientID, req.cmd.Seq}] = req.resp
	}
}

func (s *Server) handleRequest(req *request) {
	switch req.kind {
	case reqPropose:
		if err := s.node.Step(raft.Message{
			Type:    raft.MsgPropose,
			Entries: []raft.Entry{{Type: raft.EntryNormal, Data: kv.EncodeCommand(req.cmd)}},
		}); err != nil {
			req.resp <- opResult{notLeader: true, leaderID: s.node.Leader()}
			return
		}
		s.writeWaiters[clientKey{req.cmd.ClientID, req.cmd.Seq}] = req.resp
	case reqConf:
		idx, err := s.node.ProposeConfChange(req.op, req.node)
		switch {
		case errors.Is(err, raft.ErrNotLeader):
			req.resp <- opResult{notLeader: true, leaderID: s.node.Leader()}
		case err != nil:
			req.resp <- opResult{err: err}
		default:
			s.confWaiters[idx] = req.resp
		}
	case reqRead:
		s.readToken++
		token := make([]byte, 8)
		binary.BigEndian.PutUint64(token, s.readToken)
		if err := s.node.Step(raft.Message{Type: raft.MsgReadIndex, Context: token}); err != nil {
			req.resp <- opResult{notLeader: true, leaderID: s.node.Leader()}
			return
		}
		s.readWaiters[string(token)] = readWaiter{key: req.key, resp: req.resp}
	}
}

func (s *Server) drain() error {
	s.checkLeadership()

	for s.node.HasReady() {
		rd := s.node.Ready()

		if rd.Snapshot != nil {
			if err := s.stor.ApplySnapshot(*rd.Snapshot); err != nil && err != raft.ErrCompacted {
				return err
			}
		}
		if len(rd.Entries) > 0 {
			if err := s.stor.AppendEntries(rd.Entries); err != nil {
				return err
			}
		}
		if rd.HardState != nil {
			if err := s.stor.SetHardState(*rd.HardState); err != nil {
				return err
			}
		}
		if rd.MustSync {
			if err := s.stor.Sync(); err != nil {
				return err
			}
		}

		if len(rd.Messages) > 0 {
			s.tr.Send(rd.Messages)
		}

		if rd.Snapshot != nil {
			if len(rd.Snapshot.Data) > 0 {
				if err := s.sm.Restore(rd.Snapshot.Data); err != nil {
					return err
				}
			}
			if rd.Snapshot.Metadata.Index > s.applied {
				s.applied = rd.Snapshot.Metadata.Index
				s.appliedIndex.Store(s.applied)
				s.installedSnapshots.Add(1)
			}

			if _, _, err := s.stor.CompactWAL(); err != nil {
				return fmt.Errorf("server: compact WAL after installed snapshot: %w", err)
			}
		}
		for _, e := range rd.CommittedEntries {
			s.applyEntry(e)
		}
		for _, rs := range rd.ReadStates {
			s.releaseRead(rs)
		}

		s.node.Advance(raft.PersistAck{})
	}
	return s.maybeSnapshot()
}

func (s *Server) maybeSnapshot() error {
	if s.cfg.SnapshotEntries == 0 {
		return nil
	}
	snap, err := s.stor.Snapshot()
	if err != nil {
		return err
	}
	base := snap.Metadata.Index
	if s.applied <= base || s.applied-base < s.cfg.SnapshotEntries {
		return nil
	}

	term, err := s.stor.Term(s.applied)
	if err != nil {
		return nil
	}
	data, err := s.sm.Snapshot()
	if err != nil {
		return fmt.Errorf("server: state machine snapshot: %w", err)
	}
	newSnap := raft.Snapshot{
		Metadata: raft.SnapshotMetadata{Index: s.applied, Term: term, Peers: s.node.ConfAt(s.applied)},
		Data:     data,
	}
	if err := s.stor.ApplySnapshot(newSnap); err != nil && err != raft.ErrCompacted {
		return fmt.Errorf("server: install snapshot: %w", err)
	}
	if _, _, err := s.stor.CompactWAL(); err != nil {
		return fmt.Errorf("server: compact WAL: %w", err)
	}
	s.snapshots.Add(1)
	return nil
}

func (s *Server) checkLeadership() {
	isLeader := s.node.State() == raft.StateLeader
	if s.prevLeader && !isLeader {
		lead := s.node.Leader()
		for k, ch := range s.writeWaiters {
			ch <- opResult{notLeader: true, leaderID: lead}
			delete(s.writeWaiters, k)
		}
		for k, w := range s.readWaiters {
			w.resp <- opResult{notLeader: true, leaderID: lead}
			delete(s.readWaiters, k)
		}
		// A leader that stepped down because its own removal committed still has that entry to apply.
		if slices.Contains(s.node.Peers(), s.cfg.ID) {
			for k, ch := range s.confWaiters {
				ch <- opResult{notLeader: true, leaderID: lead}
				delete(s.confWaiters, k)
			}
		}
		s.pendingReads = nil
	}
	s.prevLeader = isLeader
}

func (s *Server) applyEntry(e raft.Entry) {
	if e.Index <= s.applied {
		return
	}
	s.applied = e.Index
	s.appliedIndex.Store(s.applied)
	if ch, ok := s.confWaiters[e.Index]; ok {
		ch <- opResult{}
		delete(s.confWaiters, e.Index)
	}
	if e.Type == raft.EntryNormal && len(e.Data) > 0 {
		cmd, err := kv.DecodeCommand(e.Data)
		if err != nil {
			return
		}
		res := s.sm.Apply(cmd)
		k := clientKey{cmd.ClientID, cmd.Seq}
		if ch, ok := s.writeWaiters[k]; ok {
			ch <- opResult{res: res}
			delete(s.writeWaiters, k)
		}
	}
	s.servePendingReads()
}

func (s *Server) releaseRead(rs raft.ReadState) {
	if s.applied >= rs.Index {
		s.serveRead(rs)
		return
	}
	s.pendingReads = append(s.pendingReads, rs)
}

func (s *Server) servePendingReads() {
	if len(s.pendingReads) == 0 {
		return
	}
	kept := s.pendingReads[:0]
	for _, rs := range s.pendingReads {
		if s.applied >= rs.Index {
			s.serveRead(rs)
		} else {
			kept = append(kept, rs)
		}
	}
	s.pendingReads = kept
}

func (s *Server) serveRead(rs raft.ReadState) {
	w, ok := s.readWaiters[string(rs.RequestCtx)]
	if !ok {
		return
	}
	delete(s.readWaiters, string(rs.RequestCtx))
	w.resp <- opResult{res: s.sm.Read(w.key)}
}

func (s *Server) submit(ctx context.Context, req *request) (opResult, bool) {
	req.resp = make(chan opResult, 1)
	select {
	case s.reqCh <- req:
	case <-ctx.Done():
		return opResult{}, false
	}
	select {
	case r := <-req.resp:
		return r, true
	case <-ctx.Done():
		return opResult{}, false
	}
}
