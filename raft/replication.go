package raft

func (r *raft) bcastAppend() {
	for _, id := range r.peers {
		if id == r.id {
			continue
		}
		r.sendAppend(id)
	}
}

// sendAppend fills a follower's available window. While searching for
// a common prefix, send just one batch until the follower confirms it.
func (r *raft) sendAppend(id uint64) {
	pr := r.prs[id]
	if pr == nil || pr.pendingSnapshot != 0 {
		return
	}
	limit := r.cfg.MaxInflightAppends
	if pr.Match == 0 || pr.Next > pr.Match+1 {
		limit = 1
	}
	lo := pr.nextSend()
	if lo > r.raftLog.lastIndex() {
		// A commit broadcast may have no data to send.
		r.sendBatch(id, lo, nil)
		return
	}
	for len(pr.inflight) < limit && lo <= r.raftLog.lastIndex() {
		ents, err := r.entriesToSend(lo)
		if err != nil {
			r.sendSnapshot(id)
			return
		}
		if !r.sendBatch(id, lo, ents) {
			return
		}
		hi := ents[len(ents)-1].Index
		pr.inflight = append(pr.inflight, hi)
		lo = hi + 1
	}
}

// An empty batch checks a prefix without retransmitting its payload.
func (r *raft) sendBatch(id, lo uint64, ents []Entry) bool {
	if lo < r.raftLog.firstIndex() {
		r.sendSnapshot(id)
		return false
	}
	prevTerm, err := r.raftLog.term(lo - 1)
	if err != nil {
		r.sendSnapshot(id)
		return false
	}
	r.send(Message{
		To:       id,
		Type:     MsgAppend,
		LogIndex: lo - 1,
		LogTerm:  prevTerm,
		Entries:  ents,
		Commit:   r.raftLog.committed,
	})
	return true
}

func (r *raft) entriesToSend(lo uint64) ([]Entry, error) {
	last := r.raftLog.lastIndex()
	if lo > last {
		return nil, nil
	}
	hi := last + 1
	if limit := r.cfg.MaxEntriesPerAppend; limit > 0 && hi-lo > uint64(limit) {
		hi = lo + uint64(limit)
	}
	return r.raftLog.slice(lo, hi)
}

func (r *raft) sendSnapshot(id uint64) {
	snap, err := r.raftLog.storage.Snapshot()
	if err != nil || snap.Metadata.Index == 0 {
		return
	}
	pr := r.prs[id]
	pr.inflight = pr.inflight[:0]
	pr.pendingSnapshot = snap.Metadata.Index
	s := snap
	r.send(Message{
		To:       id,
		Type:     MsgInstallSnapshot,
		Snapshot: &s,
	})
}

func (r *raft) bcastHeartbeat() {
	ctx := r.readOnly.lastPendingRequestCtx()
	r.bcastHeartbeatWithCtx(ctx)
}

func (r *raft) bcastHeartbeatWithCtx(ctx []byte) {
	for _, id := range r.peers {
		if id == r.id {
			continue
		}
		commit := min(r.prs[id].Match, r.raftLog.committed)
		r.send(Message{
			To:      id,
			Type:    MsgHeartbeat,
			Commit:  commit,
			Context: ctx,
		})
	}
}
