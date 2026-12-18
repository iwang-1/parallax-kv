package raft

import (
	"errors"
	"reflect"
	"testing"
)

func (nw *network) add(t *testing.T, id uint64, initial []uint64) {
	t.Helper()
	r, err := newRaft(testConfig(id, initial, true, int64(id)), newTestStorage())
	if err != nil {
		t.Fatal(err)
	}
	nw.peers[id] = r
	nw.ids = append(nw.ids, id)
}

func electedNetwork(t *testing.T) *network {
	t.Helper()
	nw := newNetwork(t, true, 1, 2, 3)
	nw.tickUntilLeader(1)
	if got := nw.leaders(); !reflect.DeepEqual(got, []uint64{1}) {
		t.Fatalf("leaders = %v, want [1]", got)
	}
	return nw
}

func TestConfEncodeRoundTrip(t *testing.T) {
	got, err := DecodeConf(EncodeConf([]uint64{1, 5, 9}))
	if err != nil || !reflect.DeepEqual(got, []uint64{1, 5, 9}) {
		t.Fatalf("DecodeConf = %v, %v", got, err)
	}
	if _, err := DecodeConf([]byte{1, 2, 3}); err == nil {
		t.Fatal("DecodeConf accepted a ragged payload")
	}
}

func TestAddVoterReplicatesConfigToJoiner(t *testing.T) {
	nw := electedNetwork(t)
	nw.add(t, 4, nil)
	if nw.peers[4].promotable() {
		t.Fatal("a joiner with no configuration must not campaign")
	}
	idx, err := nw.peers[1].proposeConfChange(ConfAdd, 4)
	if err != nil {
		t.Fatal(err)
	}
	nw.deliverAll()
	want := []uint64{1, 2, 3, 4}
	for _, id := range nw.ids {
		r := nw.peers[id]
		if !reflect.DeepEqual(r.peers, want) {
			t.Errorf("node %d peers = %v, want %v", id, r.peers, want)
		}
		if r.raftLog.committed < idx {
			t.Errorf("node %d committed %d, want >= %d", id, r.raftLog.committed, idx)
		}
	}
	if !nw.peers[4].promotable() {
		t.Fatal("joiner is not a voter after the entry replicated")
	}
}

func TestConfChangeGuards(t *testing.T) {
	nw := electedNetwork(t)
	leader := nw.peers[1]
	if _, err := nw.peers[2].proposeConfChange(ConfAdd, 4); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("follower: %v, want ErrNotLeader", err)
	}
	if _, err := leader.proposeConfChange(ConfAdd, 2); !errors.Is(err, ErrConfChangeNoop) {
		t.Fatalf("add existing: %v, want ErrConfChangeNoop", err)
	}
	if _, err := leader.proposeConfChange(ConfRemove, 9); !errors.Is(err, ErrConfChangeNoop) {
		t.Fatalf("remove absent: %v, want ErrConfChangeNoop", err)
	}
	nw.isolate(2)
	nw.isolate(3)
	if _, err := leader.proposeConfChange(ConfAdd, 4); err != nil {
		t.Fatal(err)
	}
	if _, err := leader.proposeConfChange(ConfAdd, 5); !errors.Is(err, ErrConfChangePending) {
		t.Fatalf("second change while first uncommitted: %v, want ErrConfChangePending", err)
	}
}

func TestConfChangeWaitsForCommitInTerm(t *testing.T) {
	r := newTestRaft(t, 1, []uint64{1, 2, 3}, false)
	r.becomeCandidate()
	r.becomeLeader()
	if _, err := r.proposeConfChange(ConfAdd, 4); !errors.Is(err, ErrConfChangeNotReady) {
		t.Fatalf("got %v, want ErrConfChangeNotReady", err)
	}
}

func TestRemoveLastVoterRefused(t *testing.T) {
	r := newTestRaft(t, 1, []uint64{1}, false)
	r.becomeCandidate()
	r.becomeLeader()
	if _, err := r.proposeConfChange(ConfRemove, 1); !errors.Is(err, ErrConfChangeEmpty) {
		t.Fatalf("got %v, want ErrConfChangeEmpty", err)
	}
}

func TestSingleNodeGrowsToTwo(t *testing.T) {
	// The entry must commit under the new configuration: with one voter it would commit alone, which
	// is the unsafe order.
	nw := newNetwork(t, true, 1)
	nw.tickUntilLeader(1)
	nw.add(t, 2, nil)
	nw.isolate(2)
	idx, err := nw.peers[1].proposeConfChange(ConfAdd, 2)
	if err != nil {
		t.Fatal(err)
	}
	nw.deliverAll()
	if got := nw.peers[1].raftLog.committed; got >= idx {
		t.Fatalf("entry %d committed (%d) without the second voter", idx, got)
	}
	nw.recover(2)
	for i := 0; i < 5 && nw.peers[1].raftLog.committed < idx; i++ {
		nw.peers[1].tick()
		nw.deliverAll()
	}
	if got := nw.peers[1].raftLog.committed; got < idx {
		t.Fatalf("entry %d never committed after the second voter returned (%d)", idx, got)
	}
}

func TestLeaderRemovesItself(t *testing.T) {
	nw := electedNetwork(t)
	idx, err := nw.peers[1].proposeConfChange(ConfRemove, 1)
	if err != nil {
		t.Fatal(err)
	}
	nw.deliverAll()
	if nw.peers[1].state == StateLeader {
		t.Fatal("removed leader kept leading after the change committed")
	}
	if nw.peers[2].raftLog.committed < idx {
		t.Fatal("remaining voters did not commit the removal")
	}
	nw.isolate(1)
	for i := 0; i < 60 && len(nw.leaders()) == 0; i++ {
		nw.peers[2].tick()
		nw.peers[3].tick()
		nw.deliverAll()
	}
	if ls := nw.leaders(); len(ls) != 1 || ls[0] == 1 {
		t.Fatalf("leaders after removal = %v, want one of 2 or 3", ls)
	}
	for i := 0; i < 40; i++ {
		nw.peers[1].tick()
	}
	if nw.peers[1].state != StateFollower {
		t.Fatalf("removed node became %v, want it to stay a follower", nw.peers[1].state)
	}
}

func TestTruncatedConfigEntryIsForgotten(t *testing.T) {
	f := newTestRaft(t, 2, []uint64{1, 2, 3}, false)
	conf := Entry{Term: 1, Index: 1, Type: EntryConfChange, Data: EncodeConf([]uint64{1, 2, 3, 4})}
	_ = f.Step(Message{Type: MsgAppend, From: 1, To: 2, Term: 1, Entries: []Entry{conf}})
	if !reflect.DeepEqual(f.peers, []uint64{1, 2, 3, 4}) {
		t.Fatalf("peers after append = %v", f.peers)
	}
	// A new leader in term 2 never saw that entry and overwrites index 1.
	normal := Entry{Term: 2, Index: 1, Type: EntryNormal, Data: []byte("x")}
	_ = f.Step(Message{Type: MsgAppend, From: 3, To: 2, Term: 2, Entries: []Entry{normal}})
	if !reflect.DeepEqual(f.peers, []uint64{1, 2, 3}) {
		t.Fatalf("peers after truncation = %v, want the original voters", f.peers)
	}
}

func TestSnapshotCarriesConfig(t *testing.T) {
	f := newTestRaft(t, 4, nil, false)
	snap := Snapshot{Metadata: SnapshotMetadata{Index: 7, Term: 2, Peers: []uint64{2, 3, 4}}}
	_ = f.Step(Message{Type: MsgInstallSnapshot, From: 2, To: 4, Term: 2, Snapshot: &snap})
	if !reflect.DeepEqual(f.peers, []uint64{2, 3, 4}) || !f.promotable() {
		t.Fatalf("peers after snapshot = %v", f.peers)
	}
	if got := f.confAt(7); !reflect.DeepEqual(got, []uint64{2, 3, 4}) {
		t.Fatalf("confAt(7) = %v", got)
	}
}

func TestConfigRecoveredFromStorage(t *testing.T) {
	st := newTestStorage()
	st.ApplySnapshot(Snapshot{Metadata: SnapshotMetadata{Index: 3, Term: 1, Peers: []uint64{1, 2, 3}}})
	st.AppendEntries([]Entry{
		{Term: 1, Index: 4, Type: EntryConfChange, Data: EncodeConf([]uint64{1, 2, 3, 5})},
		{Term: 1, Index: 5, Type: EntryNormal},
		{Term: 1, Index: 6, Type: EntryConfChange, Data: EncodeConf([]uint64{1, 2, 5})},
	})
	r, err := newRaft(testConfig(1, []uint64{1, 2, 3}, false, 1), st)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(r.peers, []uint64{1, 2, 5}) {
		t.Fatalf("peers = %v, want [1 2 5]", r.peers)
	}
	for i, want := range map[uint64][]uint64{3: {1, 2, 3}, 4: {1, 2, 3, 5}, 5: {1, 2, 3, 5}, 6: {1, 2, 5}} {
		if got := r.confAt(i); !reflect.DeepEqual(got, want) {
			t.Errorf("confAt(%d) = %v, want %v", i, got, want)
		}
	}
}
