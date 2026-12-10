package raft

import "fmt"

type unstable struct {
	snapshot *Snapshot
	entries  []Entry
	offset   uint64
}

func (u *unstable) maybeFirstIndex() (uint64, bool) {
	if u.snapshot != nil {
		return u.snapshot.Metadata.Index + 1, true
	}
	return 0, false
}

func (u *unstable) maybeLastIndex() (uint64, bool) {
	if l := len(u.entries); l != 0 {
		return u.offset + uint64(l) - 1, true
	}
	if u.snapshot != nil {
		return u.snapshot.Metadata.Index, true
	}
	return 0, false
}

func (u *unstable) maybeTerm(i uint64) (uint64, bool) {
	if i < u.offset {
		if u.snapshot != nil && u.snapshot.Metadata.Index == i {
			return u.snapshot.Metadata.Term, true
		}
		return 0, false
	}
	last, ok := u.maybeLastIndex()
	if !ok || i > last {
		return 0, false
	}
	if u.snapshot != nil && i == u.snapshot.Metadata.Index {
		return u.snapshot.Metadata.Term, true
	}
	return u.entries[i-u.offset].Term, true
}

func (u *unstable) stableTo(i, t uint64) {
	gt, ok := u.maybeTerm(i)
	if !ok || gt != t || i < u.offset {
		return
	}
	u.entries = append([]Entry(nil), u.entries[i+1-u.offset:]...)
	u.offset = i + 1
}

func (u *unstable) stableSnapTo(i uint64) {
	if u.snapshot != nil && u.snapshot.Metadata.Index == i {
		u.snapshot = nil
	}
}

func (u *unstable) restore(s Snapshot) {
	u.offset = s.Metadata.Index + 1
	u.entries = nil
	snap := s
	u.snapshot = &snap
}

func (u *unstable) truncateAppend(ents []Entry) {
	if len(ents) == 0 {
		return
	}
	first := ents[0].Index
	switch {
	case first == u.offset+uint64(len(u.entries)):
		// Append directly after the last unstable entry.
		u.entries = append(u.entries, ents...)
	case first <= u.offset:
		// Incoming entries replace the whole unstable region.
		u.offset = first
		u.entries = append([]Entry(nil), ents...)
	default:
		// Truncate the conflicting suffix, then append.
		keep := append([]Entry(nil), u.entries[:first-u.offset]...)
		u.entries = append(keep, ents...)
	}
}

type raftLog struct {
	storage   LogStorage
	unstable  unstable
	committed uint64
	applied   uint64
}

func newLog(storage LogStorage) (*raftLog, error) {
	first, err := storage.FirstIndex()
	if err != nil {
		return nil, err
	}
	last, err := storage.LastIndex()
	if err != nil {
		return nil, err
	}
	l := &raftLog{storage: storage}
	l.unstable.offset = last + 1
	// Everything through the compacted prefix is, by definition, applied and
	// committed; the raft struct raises committed further from HardState.
	l.committed = first - 1
	l.applied = first - 1
	return l, nil
}

func (l *raftLog) firstIndex() uint64 {
	if i, ok := l.unstable.maybeFirstIndex(); ok {
		return i
	}
	i, err := l.storage.FirstIndex()
	if err != nil {
		panic(err)
	}
	return i
}

func (l *raftLog) lastIndex() uint64 {
	if i, ok := l.unstable.maybeLastIndex(); ok {
		return i
	}
	i, err := l.storage.LastIndex()
	if err != nil {
		panic(err)
	}
	return i
}

func (l *raftLog) lastTerm() uint64 {
	t, err := l.term(l.lastIndex())
	if err != nil {
		panic(fmt.Sprintf("raft: unexpected error getting last term: %v", err))
	}
	return t
}

func (l *raftLog) term(i uint64) (uint64, error) {
	dummy := l.firstIndex() - 1
	if i < dummy || i > l.lastIndex() {
		return 0, nil
	}
	if t, ok := l.unstable.maybeTerm(i); ok {
		return t, nil
	}
	t, err := l.storage.Term(i)
	if err == nil {
		return t, nil
	}
	if err == ErrCompacted || err == ErrUnavailable {
		return 0, err
	}
	panic(err)
}

func (l *raftLog) matchTerm(i, t uint64) bool {
	gt, err := l.term(i)
	if err != nil {
		return false
	}
	return gt == t
}

func (l *raftLog) append(ents ...Entry) uint64 {
	if len(ents) == 0 {
		return l.lastIndex()
	}
	l.unstable.truncateAppend(ents)
	return l.lastIndex()
}

func (l *raftLog) findConflict(ents []Entry) uint64 {
	for _, e := range ents {
		if !l.matchTerm(e.Index, e.Term) {
			return e.Index
		}
	}
	return 0
}

func (l *raftLog) maybeAppend(index, logTerm, committed uint64, ents []Entry) (uint64, bool) {
	if !l.matchTerm(index, logTerm) {
		return 0, false
	}
	lastnewi := index + uint64(len(ents))
	conflict := l.findConflict(ents)
	switch {
	case conflict == 0:
		// All entries already present; nothing to append.
	case conflict <= l.committed:
		panic(fmt.Sprintf("raft: conflict at committed index %d", conflict))
	default:
		off := index + 1
		l.append(ents[conflict-off:]...)
	}
	l.commitTo(min(committed, lastnewi))
	return lastnewi, true
}

func (l *raftLog) commitTo(tocommit uint64) {
	if l.committed < tocommit {
		if tocommit > l.lastIndex() {
			panic(fmt.Sprintf("raft: commit %d out of range [lastIndex %d]", tocommit, l.lastIndex()))
		}
		l.committed = tocommit
	}
}

func (l *raftLog) appliedTo(i uint64) {
	if i == 0 {
		return
	}
	if l.committed < i || i < l.applied {
		panic(fmt.Sprintf("raft: applied %d out of range [prevApplied %d, committed %d]", i, l.applied, l.committed))
	}
	l.applied = i
}

func (l *raftLog) stableTo(i, t uint64)  { l.unstable.stableTo(i, t) }
func (l *raftLog) stableSnapTo(i uint64) { l.unstable.stableSnapTo(i) }

func (l *raftLog) restore(s Snapshot) {
	l.committed = s.Metadata.Index
	if l.applied < s.Metadata.Index {
		l.applied = s.Metadata.Index
	}
	l.unstable.restore(s)
}

func (l *raftLog) slice(lo, hi uint64) ([]Entry, error) {
	if lo >= hi {
		return nil, nil
	}
	fi := l.firstIndex()
	if lo < fi {
		return nil, ErrCompacted
	}
	last := l.lastIndex()
	if hi > last+1 {
		hi = last + 1
	}
	var ents []Entry
	uoff := l.unstable.offset
	// Storage portion: [lo, min(hi, uoff)).
	if lo < uoff {
		shi := min(hi, uoff)
		se, err := l.storage.Entries(lo, shi)
		if err != nil {
			return nil, err
		}
		ents = append(ents, se...)
	}
	// Unstable portion: [max(lo, uoff), hi).
	if hi > uoff {
		ulo := max(lo, uoff)
		ents = append(ents, l.unstable.entries[ulo-uoff:hi-uoff]...)
	}
	return ents, nil
}

func (l *raftLog) nextCommittedEnts() []Entry {
	lo := l.applied + 1
	hi := l.committed + 1
	if lo >= hi {
		return nil
	}
	// Do not surface entries still buffered as an unstable snapshot boundary.
	if lo < l.firstIndex() {
		lo = l.firstIndex()
	}
	if lo >= hi {
		return nil
	}
	ents, err := l.slice(lo, hi)
	if err != nil {
		panic(err)
	}
	return ents
}

func (l *raftLog) hasNextCommittedEnts() bool {
	lo := max(l.applied+1, l.firstIndex())
	return l.committed+1 > lo
}

func (l *raftLog) isUpToDate(lasti, term uint64) bool {
	return term > l.lastTerm() || (term == l.lastTerm() && lasti >= l.lastIndex())
}

func (l *raftLog) maybeCommit(maxIndex, term uint64) bool {
	if maxIndex > l.committed {
		if t, _ := l.term(maxIndex); t == term {
			l.commitTo(maxIndex)
			return true
		}
	}
	return false
}
