package raft

// Step is the single entry point for all inputs.
func (r *raft) Step(m Message) error {
	switch m.Type {
	case MsgPropose:
		return r.stepPropose(m)
	case MsgReadIndex:
		return r.stepReadIndex(m)
	}

	if (m.Type == MsgVote || m.Type == MsgPreVote) &&
		r.lead != None && r.Vote != m.From &&
		r.electionElapsed < r.cfg.ElectionTicks {
		respType := MsgVoteResp
		if m.Type == MsgPreVote {
			respType = MsgPreVoteResp
		}
		resp := Message{To: m.From, Type: respType, Reject: true}
		if m.Type == MsgPreVote {
			resp.Term = m.Term
		} else {
			resp.Term = r.Term
		}
		r.send(resp)
		return nil
	}

	switch {
	case m.Term == 0:
	case m.Term > r.Term:
		if m.Type == MsgPreVote {
			// Do NOT bump our term for a PreVote probe; a PreVote never changes term.
			break
		}
		if m.Type == MsgPreVoteResp && !m.Reject {
			// A granted PreVoteResp carries the future term; do not adopt
			// it - the candidate transition raises the term itself.
			break
		}

		lead := m.From
		if m.Type == MsgVote {
			lead = None
		}
		r.becomeFollower(m.Term, lead)
	case m.Term < r.Term:
		switch m.Type {
		case MsgAppend, MsgHeartbeat, MsgInstallSnapshot:
			r.send(Message{To: m.From, Type: msgRespType(m.Type)})
		case MsgPreVote:
			r.send(Message{To: m.From, Type: MsgPreVoteResp, Term: r.Term, Reject: true})
		}
		return nil
	}

	switch m.Type {
	case MsgPreVote, MsgVote:
		r.handleVoteRequest(m)
		return nil
	}

	switch r.state {
	case StateFollower:
		r.stepFollower(m)
	case StatePreCandidate, StateCandidate:
		r.stepCandidate(m)
	case StateLeader:
		r.stepLeader(m)
	}
	return nil
}

func msgRespType(t MessageType) MessageType {
	switch t {
	case MsgAppend:
		return MsgAppendResp
	case MsgHeartbeat:
		return MsgHeartbeatResp
	case MsgInstallSnapshot:
		return MsgInstallSnapshotResp
	default:
		return MsgUnknown
	}
}

func (r *raft) handleVoteRequest(m Message) {
	respType := MsgVoteResp
	if m.Type == MsgPreVote {
		respType = MsgPreVoteResp
	}

	upToDate := r.raftLog.isUpToDate(m.LogIndex, m.LogTerm)
	var grant bool
	switch m.Type {
	case MsgPreVote:
		grant = upToDate && m.Term > r.Term
	case MsgVote:
		canVote := r.Vote == m.From || (r.Vote == None && r.lead == None) || m.Term > r.Term
		grant = canVote && upToDate
		if grant {
			r.Vote = m.From
			r.electionElapsed = 0
		}
	}

	resp := Message{To: m.From, Type: respType, Reject: !grant}
	if m.Type == MsgPreVote {
		resp.Term = m.Term
	}
	r.send(resp)
}

func (r *raft) stepPropose(m Message) error {
	if r.state != StateLeader {
		return ErrNotLeader
	}
	if len(m.Entries) == 0 {
		return nil
	}
	es := make([]Entry, len(m.Entries))
	copy(es, m.Entries)
	for i := range es {
		es[i].Type = EntryNormal
	}
	r.appendEntry(es...)
	r.bcastAppend()
	return nil
}

func (r *raft) stepReadIndex(m Message) error {
	if r.state != StateLeader {
		return ErrNotLeader
	}
	if !r.committedEntryInCurrentTerm() {
		r.pendingReadIndexMessages = append(r.pendingReadIndexMessages, m)
		return nil
	}
	r.sendReadIndex(m)
	return nil
}

func (r *raft) committedEntryInCurrentTerm() bool {
	term, err := r.raftLog.term(r.raftLog.committed)
	return err == nil && term == r.Term
}

func (r *raft) releasePendingReadIndexMessages() {
	if r.state != StateLeader || !r.committedEntryInCurrentTerm() {
		return
	}
	pending := r.pendingReadIndexMessages
	r.pendingReadIndexMessages = nil
	for _, m := range pending {
		r.sendReadIndex(m)
	}
}

func (r *raft) sendReadIndex(m Message) {
	if len(r.peers) == 1 {
		r.readStates = append(r.readStates, ReadState{Index: r.raftLog.committed, RequestCtx: m.Context})
		return
	}

	r.readOnly.addRequest(r.raftLog.committed, m)
	r.readOnly.recvAck(r.id, m.Context)
	r.bcastHeartbeatWithCtx(m.Context)
}
