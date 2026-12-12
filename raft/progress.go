package raft

// Only Match is evidence for a quorum. Next is the start of the unconfirmed
// suffix, or the next probe position while locating a common prefix. The
// speculative send cursor is derived from the last outstanding batch.
type progress struct {
	Match uint64
	Next  uint64

	// Ordered inclusive end indexes, never entry payloads. An acknowledgement
	// for a later batch also confirms every preceding batch.
	inflight        []uint64
	pendingSnapshot uint64
}

func (pr *progress) nextSend() uint64 {
	if n := len(pr.inflight); n > 0 {
		return pr.inflight[n-1] + 1
	}
	return pr.Next
}

func (pr *progress) maybeUpdate(n uint64) bool {
	if n <= pr.Match {
		return false
	}
	pr.Match = n
	pr.Next = max(pr.Next, n+1)
	if n >= pr.pendingSnapshot {
		pr.pendingSnapshot = 0
	}
	i := 0
	for i < len(pr.inflight) && pr.inflight[i] <= n {
		i++
	}
	if i > 0 {
		pr.inflight = pr.inflight[:copy(pr.inflight, pr.inflight[i:])]
	}
	return true
}

func (pr *progress) maybeDecrTo(rejected, hint uint64) bool {
	// A reordered rejection must neither undo an ACK nor resurrect a
	// speculative suffix discarded by a newer probe or snapshot.
	if pr.pendingSnapshot != 0 || rejected <= pr.Match || rejected >= pr.nextSend() {
		return false
	}
	pr.inflight = pr.inflight[:0]
	pr.Next = max(pr.Match+1, min(rejected, hint+1))
	return true
}
