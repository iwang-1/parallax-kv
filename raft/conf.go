package raft

import (
	"encoding/binary"
	"errors"
	"slices"
)

// Membership changes use the single-server rule from the Raft dissertation (section 4.1): the leader adds
// or removes one voter at a time, so any two consecutive configurations share a quorum. A node uses the
// latest configuration in its log whether or not it is committed, and drops it if the entry is truncated.

var (
	// ErrConfChangePending means an earlier configuration entry has not committed yet.
	ErrConfChangePending = errors.New("raft: a configuration change is still uncommitted")
	// ErrConfChangeNotReady means the leader has not committed an entry in its own term. Changing
	// membership earlier can let two leaders in different configurations overlap.
	ErrConfChangeNotReady = errors.New("raft: leader has not committed an entry in its term")
	// ErrConfChangeNoop means the node is already a voter (add) or is not one (remove).
	ErrConfChangeNoop = errors.New("raft: configuration change has no effect")
	// ErrConfChangeEmpty means the change would leave no voters.
	ErrConfChangeEmpty = errors.New("raft: configuration change would remove the last voter")
)

// ConfOp selects an add or a remove.
type ConfOp uint8

const (
	ConfAdd ConfOp = iota + 1
	ConfRemove
)

// EncodeConf serializes a voter set as the Data of an EntryConfChange.
func EncodeConf(peers []uint64) []byte {
	b := make([]byte, 0, 8*len(peers))
	for _, id := range peers {
		b = binary.BigEndian.AppendUint64(b, id)
	}
	return b
}

// DecodeConf is the inverse of EncodeConf.
func DecodeConf(b []byte) ([]uint64, error) {
	if len(b)%8 != 0 {
		return nil, errors.New("raft: malformed configuration entry")
	}
	peers := make([]uint64, 0, len(b)/8)
	for ; len(b) > 0; b = b[8:] {
		peers = append(peers, binary.BigEndian.Uint64(b))
	}
	return peers, nil
}

type confPoint struct {
	index uint64
	peers []uint64 // sorted
}

func sortedCopy(p []uint64) []uint64 {
	out := append([]uint64(nil), p...)
	slices.Sort(out)
	return out
}

// loadConf rebuilds the configuration history from the latest snapshot and the log after it.
func (r *raft) loadConf(initial []uint64) error {
	base := confPoint{peers: sortedCopy(initial)}
	snap, err := r.raftLog.storage.Snapshot()
	if err != nil {
		return err
	}
	if snap.Metadata.Index > 0 && len(snap.Metadata.Peers) > 0 {
		base = confPoint{index: snap.Metadata.Index, peers: sortedCopy(snap.Metadata.Peers)}
	}
	r.confs = []confPoint{base}
	first, last := r.raftLog.firstIndex(), r.raftLog.lastIndex()
	if first <= last {
		ents, err := r.raftLog.slice(first, last+1)
		if err != nil {
			return err
		}
		if err := r.noteConfEntries(ents); err != nil {
			return err
		}
	}
	r.peers = r.confs[len(r.confs)-1].peers
	return nil
}

// noteConfEntries records the configuration entries in ents, which must extend the history in index order.
func (r *raft) noteConfEntries(ents []Entry) error {
	for _, e := range ents {
		if e.Type != EntryConfChange {
			continue
		}
		peers, err := DecodeConf(e.Data)
		if err != nil {
			return err
		}
		r.confs = append(r.confs, confPoint{index: e.Index, peers: sortedCopy(peers)})
	}
	return nil
}

// dropConfFrom forgets configuration entries at index >= i (a truncated log suffix).
func (r *raft) dropConfFrom(i uint64) {
	for len(r.confs) > 1 && r.confs[len(r.confs)-1].index >= i {
		r.confs = r.confs[:len(r.confs)-1]
	}
}

// confAt returns the voter set in effect at log index i.
func (r *raft) confAt(i uint64) []uint64 {
	for k := len(r.confs) - 1; k > 0; k-- {
		if r.confs[k].index <= i {
			return r.confs[k].peers
		}
	}
	return r.confs[0].peers
}

// adoptConf switches to the latest configuration in the history and, on a leader, matches the progress
// table to it. A leader that removed itself keeps its own entry so it can still append and count its log.
func (r *raft) adoptConf() {
	r.peers = r.confs[len(r.confs)-1].peers
	if r.state != StateLeader {
		return
	}
	last := r.raftLog.lastIndex()
	next := make(map[uint64]*progress, len(r.peers)+1)
	for _, id := range r.peers {
		if pr, ok := r.prs[id]; ok {
			next[id] = pr
		} else {
			next[id] = &progress{Next: last + 1}
		}
	}
	if _, ok := next[r.id]; !ok {
		next[r.id] = r.prs[r.id]
	}
	r.prs = next
}

func (r *raft) isVoter(id uint64) bool {
	_, ok := slices.BinarySearch(r.peers, id)
	return ok
}

func (r *raft) proposeConfChange(op ConfOp, id uint64) (uint64, error) {
	if r.state != StateLeader {
		return 0, ErrNotLeader
	}
	if !r.committedEntryInCurrentTerm() {
		return 0, ErrConfChangeNotReady
	}
	if r.confs[len(r.confs)-1].index > r.raftLog.committed {
		return 0, ErrConfChangePending
	}
	next := slices.Clone(r.peers)
	switch {
	case op == ConfAdd && !r.isVoter(id):
		next = sortedCopy(append(next, id))
	case op == ConfRemove && r.isVoter(id):
		next = slices.DeleteFunc(next, func(p uint64) bool { return p == id })
		if len(next) == 0 {
			return 0, ErrConfChangeEmpty
		}
	default:
		return 0, ErrConfChangeNoop
	}
	index := r.raftLog.lastIndex() + 1
	r.confs = append(r.confs, confPoint{index: index, peers: next})
	// The entry must commit under the new configuration, so adopt it before appending.
	r.adoptConf()
	r.appendEntry(Entry{Type: EntryConfChange, Data: EncodeConf(next)})
	r.bcastAppend()
	return index, nil
}

// stepDownIfRemoved ends the leadership of a leader whose own removal has committed.
func (r *raft) stepDownIfRemoved() {
	if r.state == StateLeader && !r.isVoter(r.id) && r.confs[len(r.confs)-1].index <= r.raftLog.committed {
		r.becomeFollower(r.Term, None)
	}
}

// replaceConfFrom applies a log suffix that replaced entries from index conflict on.
func (r *raft) replaceConfFrom(conflict uint64, ents []Entry) {
	r.dropConfFrom(conflict)
	for i, e := range ents {
		if e.Index >= conflict {
			// DecodeConf was validated by the leader that wrote the entry; a corrupt one must not be adopted silently.
			if err := r.noteConfEntries(ents[i:]); err != nil {
				panic(err)
			}
			break
		}
	}
	r.adoptConf()
}
