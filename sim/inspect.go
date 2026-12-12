package sim

import "fmt"

// ReplicaView is a point-in-time view of persisted indexes and volatile role.
// While a process is offline, its last log index and term remain on disk but
// it has no live state machine. Applied is then zero.
type ReplicaView struct {
	ID      uint64
	Role    string
	Term    uint64
	Last    uint64
	Commit  uint64
	Applied uint64
	Base    uint64 // index covered by compaction
}

// Replicas returns snapshots in member order, without scheduling events,
// advancing randomness, or changing the trace used for replay verification.
func (s *Simulator) Replicas() ([]ReplicaView, error) {
	out := make([]ReplicaView, 0, len(s.peers))
	for _, id := range s.peers {
		ns := s.nodes[id]
		hs, err := ns.storage.HardState()
		if err != nil {
			return nil, fmt.Errorf("node %d hard state: %w", id, err)
		}
		last, err := ns.storage.LastIndex()
		if err != nil {
			return nil, fmt.Errorf("node %d log: %w", id, err)
		}
		first, err := ns.storage.FirstIndex()
		if err != nil {
			return nil, fmt.Errorf("node %d compacted prefix: %w", id, err)
		}
		role := "offline"
		if !ns.crashed {
			role = ns.node.State().String()
		}
		out = append(out, ReplicaView{
			ID: id, Role: role, Term: hs.Term, Last: last, Commit: hs.Commit,
			Applied: ns.applied, Base: first - 1,
		})
	}
	return out, nil
}
