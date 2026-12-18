package sim

import (
	"slices"
	"testing"
)

// TestMembershipChurnIsNotVacuous guards the scenario itself: if the churn loop silently stopped changing
// the voter set, the soak would pass while testing nothing.
func TestMembershipChurnIsNotVacuous(t *testing.T) {
	grew, shrank, lateSnapshots := 0, 0, 0
	for seed := uint64(1); seed <= 20; seed++ {
		s, err := NewScenario("membership-churn", seed)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.RunUntil(scenarioRunTime); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		if err := s.CheckLinearizability(); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		if len(s.History().Operations()) == 0 {
			t.Fatalf("seed %d: no client operation completed", seed)
		}
		idx := make([]uint64, 0, len(s.confs))
		for i := range s.confs {
			idx = append(idx, i)
		}
		slices.Sort(idx)
		for k := 1; k < len(idx); k++ {
			if len(s.confs[idx[k]]) > len(s.confs[idx[k-1]]) {
				grew++
			} else {
				shrank++
			}
		}
		for _, id := range s.peers[3:] {
			if snap, _ := s.nodes[id].storage.Snapshot(); snap.Metadata.Index > 0 {
				lateSnapshots++
			}
		}
	}
	if grew < 20 || shrank < 20 {
		t.Fatalf("20 seeds committed %d additions and %d removals, want at least 20 of each", grew, shrank)
	}
	if lateSnapshots == 0 {
		t.Fatal("no node that started outside the voter set ever held a snapshot")
	}
	t.Logf("20 seeds: %d additions, %d removals, %d late joiners holding snapshots", grew, shrank, lateSnapshots)
}
