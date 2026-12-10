package raft

import "testing"

// TestFigure8CommitRule is the regression test for the Raft Figure-8 hazard: a leader must not consider an
// entry from a prior term committed merely because it is stored on a majority; it may only be committed.
func TestFigure8CommitRule(t *testing.T) {
	r := newTestRaft(t, 1, []uint64{1, 2, 3}, false)

	r.becomeCandidate() // term 1
	r.becomeLeader()    // appends noop at index 1, term 1
	r.Term = 2
	r.prs = map[uint64]*progress{
		1: {Match: 1, Next: 2},
		2: {Match: 1, Next: 2}, // index 1 (term 1) on a majority
		3: {Match: 0, Next: 2},
	}
	r.raftLog.committed = 0

	if r.maybeCommit() {
		t.Fatalf("prior-term entry must not be committed by replica count")
	}
	if r.raftLog.committed != 0 {
		t.Fatalf("committed = %d, want 0 (Figure-8 restriction)", r.raftLog.committed)
	}

	r.appendEntry(Entry{Type: EntryNormal, Data: []byte("cur")})
	r.prs[2].maybeUpdate(2) // node 2 stores index 2
	if !r.maybeCommit() {
		t.Fatalf("current-term entry on majority must commit")
	}
	if r.raftLog.committed != 2 {
		t.Fatalf("committed = %d, want 2", r.raftLog.committed)
	}
}

// TestCommitAdvancesByMedianMatch verifies the commit index tracks the majority-matched index (the median
// of Match values) for current-term entries.
func TestCommitAdvancesByMedianMatch(t *testing.T) {
	r := newTestRaft(t, 1, []uint64{1, 2, 3, 4, 5}, false)
	r.becomeCandidate()
	r.becomeLeader() // noop at index 1, term 1
	r.appendEntry(Entry{Type: EntryNormal})
	r.appendEntry(Entry{Type: EntryNormal}) // indices 2,3 term 1

	r.prs[2].maybeUpdate(3)
	r.prs[3].maybeUpdate(3)
	r.prs[4].maybeUpdate(1)
	r.prs[5].maybeUpdate(1)
	if !r.maybeCommit() {
		t.Fatalf("expected commit to advance")
	}
	if r.raftLog.committed != 3 {
		t.Fatalf("committed = %d, want 3", r.raftLog.committed)
	}

	before := r.raftLog.committed
	r.prs[3] = &progress{Match: 1, Next: 2}
	r.maybeCommit()
	if r.raftLog.committed != before {
		t.Fatalf("commit regressed from %d to %d", before, r.raftLog.committed)
	}
}
