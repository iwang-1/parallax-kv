package server

import (
	"math/rand"
	"reflect"
	"testing"

	"github.com/iwang-1/parallax-kv/raft"
	"github.com/iwang-1/parallax-kv/storage/disk"
)

// A restarted node must rebuild its voter set from the WAL and snapshot, not from its flags.
func TestVoterSetRecoveredFromDisk(t *testing.T) {
	dir := t.TempDir()
	st, err := disk.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.AppendEntries([]raft.Entry{
		{Term: 1, Index: 1, Type: raft.EntryNoop},
		{Term: 1, Index: 2, Type: raft.EntryConfChange, Data: raft.EncodeConf([]uint64{1, 2, 3, 4})},
		{Term: 1, Index: 3, Type: raft.EntryConfChange, Data: raft.EncodeConf([]uint64{2, 3, 4})},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.Sync(); err != nil {
		t.Fatal(err)
	}
	st.Close()

	st, err = disk.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	n, err := raft.NewNode(raft.Config{ID: 4, ElectionTicks: 10, HeartbeatTicks: 1, Rand: rand.New(rand.NewSource(1))}, st)
	if err != nil {
		t.Fatal(err)
	}
	if got := n.Peers(); !reflect.DeepEqual(got, []uint64{2, 3, 4}) {
		t.Fatalf("Peers = %v, want [2 3 4]", got)
	}
}
