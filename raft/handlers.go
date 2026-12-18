package raft

func (r *raft) stepFollower(m Message) {
	switch m.Type {
	case MsgAppend:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleAppend(m)
	case MsgHeartbeat:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleHeartbeat(m)
	case MsgInstallSnapshot:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleSnapshot(m)
	}
}

func (r *raft) stepCandidate(m Message) {
	myVoteResp := MsgVoteResp
	if r.state == StatePreCandidate {
		myVoteResp = MsgPreVoteResp
	}
	switch m.Type {
	case MsgAppend:
		r.becomeFollower(m.Term, m.From)
		r.handleAppend(m)
	case MsgHeartbeat:
		r.becomeFollower(m.Term, m.From)
		r.handleHeartbeat(m)
	case MsgInstallSnapshot:
		r.becomeFollower(m.Term, m.From)
		r.handleSnapshot(m)
	case myVoteResp:
		r.recordVote(m.From, !m.Reject)
		granted := r.tallyGranted()
		rejected := r.tallyRejected()
		switch {
		case granted >= r.quorum():
			if r.state == StatePreCandidate {
				r.becomeCandidate()
				r.solicitVotes(MsgVote, r.Term)
			} else {
				r.becomeLeader()
				r.bcastAppend()
			}
		case rejected >= r.quorum():
			r.becomeFollower(r.Term, None)
		}
	}
}

func (r *raft) stepLeader(m Message) {
	switch m.Type {
	case MsgAppendResp, MsgInstallSnapshotResp:
		r.handleAppendResp(m)
	case MsgHeartbeatResp:
		r.handleHeartbeatResp(m)
	}
}

func (r *raft) handleAppend(m Message) {
	if m.LogIndex < r.raftLog.committed {
		r.send(Message{To: m.From, Type: MsgAppendResp, LogIndex: r.raftLog.committed})
		return
	}
	conflict := r.raftLog.findConflict(m.Entries)
	if mlastIndex, ok := r.raftLog.maybeAppend(m.LogIndex, m.LogTerm, m.Commit, m.Entries); ok {
		if conflict != 0 {
			r.replaceConfFrom(conflict, m.Entries)
		}
		r.send(Message{To: m.From, Type: MsgAppendResp, LogIndex: mlastIndex})
		return
	}

	hintIndex := min(m.LogIndex, r.raftLog.lastIndex())
	hintIndex, hintTerm := r.findConflictByTerm(hintIndex, m.LogTerm)
	r.send(Message{
		To:         m.From,
		Type:       MsgAppendResp,
		LogIndex:   m.LogIndex,
		Reject:     true,
		RejectHint: hintIndex,
		HintTerm:   hintTerm,
	})
}

func (r *raft) findConflictByTerm(index, term uint64) (uint64, uint64) {
	for index > 0 {
		t, err := r.raftLog.term(index)
		if err != nil {
			break
		}
		if t <= term {
			return index, t
		}
		index--
	}
	return index, 0
}

func (r *raft) handleHeartbeat(m Message) {
	r.raftLog.commitTo(min(m.Commit, r.raftLog.lastIndex()))
	r.send(Message{To: m.From, Type: MsgHeartbeatResp, Context: m.Context})
}

func (r *raft) handleSnapshot(m Message) {
	if m.Snapshot == nil {
		return
	}
	if r.restore(*m.Snapshot) {
		r.send(Message{To: m.From, Type: MsgInstallSnapshotResp, LogIndex: r.raftLog.lastIndex()})
	} else {
		r.send(Message{To: m.From, Type: MsgInstallSnapshotResp, LogIndex: r.raftLog.committed})
	}
}

func (r *raft) restore(snap Snapshot) bool {
	if snap.Metadata.Index <= r.raftLog.committed {
		return false
	}

	if r.raftLog.matchTerm(snap.Metadata.Index, snap.Metadata.Term) {
		r.raftLog.commitTo(snap.Metadata.Index)
		return false
	}
	r.raftLog.restore(snap)
	if len(snap.Metadata.Peers) > 0 {
		r.confs = []confPoint{{index: snap.Metadata.Index, peers: sortedCopy(snap.Metadata.Peers)}}
		r.adoptConf()
	}
	return true
}

func (r *raft) handleAppendResp(m Message) {
	pr := r.prs[m.From]
	if pr == nil {
		return
	}
	if m.Reject {
		if pr.maybeDecrTo(m.LogIndex, r.decrHint(m)) {
			r.sendAppend(m.From)
		}
		return
	}
	if !pr.maybeUpdate(m.LogIndex) {
		return
	}
	if r.maybeCommit() {
		r.bcastAppend()
		r.stepDownIfRemoved()
	} else if pr.nextSend() <= r.raftLog.lastIndex() {
		// A slow follower catching up behind the commit index must not
		// have to wait for the next proposal or heartbeat.
		r.sendAppend(m.From)
	}
}

func (r *raft) decrHint(m Message) uint64 {
	hint := m.RejectHint
	if m.HintTerm > 0 {
		li := r.raftLog.lastIndex()
		if hint > li {
			hint = li
		}
		for hint > 0 {
			t, err := r.raftLog.term(hint)
			if err != nil || t <= m.HintTerm {
				break
			}
			hint--
		}
	}
	return hint
}

func (r *raft) handleHeartbeatResp(m Message) {
	pr := r.prs[m.From]
	if pr != nil && pr.Match < r.raftLog.lastIndex() {
		switch {
		case pr.pendingSnapshot != 0:
			r.sendSnapshot(m.From)
		case len(pr.inflight) > 0:
			// Recover both a lost data batch and a lost ACK, even when
			// the window is full and the leader is otherwise idle.
			r.sendBatch(m.From, pr.nextSend(), nil)
		default:
			r.sendAppend(m.From)
		}
	}
	if len(m.Context) == 0 {
		return
	}
	if r.readOnly.recvAck(m.From, m.Context) < r.quorum() {
		return
	}
	for _, rs := range r.readOnly.advance(m.Context) {
		r.readStates = append(r.readStates, ReadState{Index: rs.index, RequestCtx: rs.req.Context})
	}
}
