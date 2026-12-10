package raft

type readIndexStatus struct {
	index uint64
	req   Message
	acks  map[uint64]bool
}

type readOnly struct {
	pendingReadIndex map[string]*readIndexStatus
	readIndexQueue   []string
}

func newReadOnly() *readOnly {
	return &readOnly{pendingReadIndex: make(map[string]*readIndexStatus)}
}

func (ro *readOnly) addRequest(idx uint64, m Message) {
	s := string(m.Context)
	if _, ok := ro.pendingReadIndex[s]; ok {
		return
	}
	ro.pendingReadIndex[s] = &readIndexStatus{index: idx, req: m, acks: make(map[uint64]bool)}
	ro.readIndexQueue = append(ro.readIndexQueue, s)
}

func (ro *readOnly) recvAck(id uint64, context []byte) int {
	rs, ok := ro.pendingReadIndex[string(context)]
	if !ok {
		return 0
	}
	rs.acks[id] = true
	return len(rs.acks)
}

func (ro *readOnly) advance(context []byte) []*readIndexStatus {
	target := string(context)
	var rss []*readIndexStatus
	found := false
	i := 0
	for _, ctx := range ro.readIndexQueue {
		i++
		rs, ok := ro.pendingReadIndex[ctx]
		if !ok {
			continue
		}
		rss = append(rss, rs)
		if ctx == target {
			found = true
			break
		}
	}
	if !found {
		return nil
	}
	ro.readIndexQueue = ro.readIndexQueue[i:]
	for _, rs := range rss {
		delete(ro.pendingReadIndex, string(rs.req.Context))
	}
	return rss
}

func (ro *readOnly) lastPendingRequestCtx() []byte {
	if len(ro.readIndexQueue) == 0 {
		return nil
	}
	return ro.pendingReadIndex[ro.readIndexQueue[len(ro.readIndexQueue)-1]].req.Context
}
