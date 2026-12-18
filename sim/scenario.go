package sim

import (
	"fmt"
	"sort"

	"github.com/iwang-1/parallax-kv/raft"
)

// This file defines the nemesis scenarios: named, seed-parameterized fault programs that drive the
// simulator through realistic distributed-systems failure modes.

// Scenario is one named nemesis program.
type Scenario struct {
	Name string
	// config mutates the base config (may be nil for "network as-is").
	config func(c *Config)
	// arm installs the dynamic fault schedule (may be nil for a purely
	// static-network scenario like message loss).
	arm func(s *Simulator)
}

// ScenarioNames lists the scenarios in a stable order.
var ScenarioNames = []string{
	"partition-leader",
	"partition-random-half",
	"crash-leader-loop",
	"30pct-loss",
	"dup+delay",
	"mixed-chaos",
	"snapshot-under-partition",
	"membership-churn",
}

var scenarios = map[string]Scenario{
	"partition-leader": {
		Name:   "partition-leader",
		config: func(c *Config) {}, // clean-ish network; faults are structural
		arm:    armPartitionLeader,
	},
	"partition-random-half": {
		Name:   "partition-random-half",
		config: func(c *Config) {},
		arm:    armPartitionRandomHalf,
	},
	"crash-leader-loop": {
		Name:   "crash-leader-loop",
		config: func(c *Config) {},
		arm:    armCrashLeaderLoop,
	},
	"30pct-loss": {
		Name: "30pct-loss",
		config: func(c *Config) {
			c.Net.DropRate = 0.30
			c.Net.DupRate = 0.02
		},
		arm: nil,
	},
	"dup+delay": {
		Name: "dup+delay",
		config: func(c *Config) {
			c.Net.DropRate = 0.02
			c.Net.DupRate = 0.30

			c.Net.DelayMin = 1 * Millisecond
			c.Net.DelayMax = 30 * Millisecond
		},
		arm: nil,
	},
	"mixed-chaos": {
		Name: "mixed-chaos",
		config: func(c *Config) {
			c.Net.DropRate = 0.10
			c.Net.DupRate = 0.10
			c.Net.DelayMin = 1 * Millisecond
			c.Net.DelayMax = 20 * Millisecond
		},
		arm: armMixedChaos,
	},
	"snapshot-under-partition": {
		Name: "snapshot-under-partition",
		config: func(c *Config) {
			c.SnapshotEntries = 16
		},
		arm: armSnapshotUnderPartition,
	},
	"membership-churn": {
		Name: "membership-churn",
		config: func(c *Config) {
			c.Nodes = 5
			c.InitialVoters = 3
			c.SnapshotEntries = 16
			c.Net.DropRate = 0.05
			c.Net.DupRate = 0.05
			c.Net.DelayMax = 15 * Millisecond
		},
		arm: armMembershipChurn,
	},
}

// ScenarioBaseConfig is the base run config all scenarios build on: a 3-node cluster, a fast
// lightly-perturbed network, and a small-keyspace mixed workload (contention is what makes linearizability checking bite).
func ScenarioBaseConfig(seed uint64) Config {
	return Config{
		Seed:                seed,
		Nodes:               3,
		MaxEntriesPerAppend: 128,
		MaxInflightAppends:  4,
		ElectionTicks:       10,
		HeartbeatTicks:      1,
		TickEvery:           10 * Millisecond,
		Net: NetworkConfig{
			DelayMin: 1 * Millisecond,
			DelayMax: 5 * Millisecond,
			DropRate: 0.02,
			DupRate:  0.02,
		},
		Workload: WorkloadConfig{
			Clients:     6,
			Keys:        4,
			ThinkMin:    1 * Millisecond,
			ThinkMax:    15 * Millisecond,
			PutRatio:    0.5,
			DeleteRatio: 0.1,
			CasRatio:    0.2,
		},
	}
}

// NewScenario builds a simulator for the named scenario and seed with the scenario's static config applied
// and its dynamic fault schedule armed.
func NewScenario(name string, seed uint64) (*Simulator, error) {
	sc, ok := scenarios[name]
	if !ok {
		return nil, fmt.Errorf("sim: unknown scenario %q", name)
	}
	cfg := ScenarioBaseConfig(seed)
	if sc.config != nil {
		sc.config(&cfg)
	}
	s, err := New(cfg)
	if err != nil {
		return nil, err
	}
	s.scenario = name
	if sc.arm != nil {
		sc.arm(s)
	}
	return s, nil
}

func (s *Simulator) scheduleFault(after VirtualTime, fn func()) {
	s.schedule(after, "", 0, "", fn)
}

func (s *Simulator) drawDur(lo, hi VirtualTime) VirtualTime {
	if hi <= lo {
		return lo
	}
	return lo + VirtualTime(s.rng.Int63n(int64(hi-lo)+1))
}

func (s *Simulator) liveLeader() uint64 {
	for _, id := range s.peers {
		ns := s.nodes[id]
		if ns == nil || ns.crashed || ns.node == nil {
			continue
		}
		if ns.node.State() == raft.StateLeader {
			return id
		}
	}
	return 0
}

func (s *Simulator) aLiveFollower() uint64 {
	lead := s.liveLeader()
	for _, id := range s.peers {
		ns := s.nodes[id]
		if ns == nil || ns.crashed || ns.node == nil {
			continue
		}
		if id != lead {
			return id
		}
	}
	return 0
}

func (s *Simulator) liveNodes() []uint64 {
	var out []uint64
	for _, id := range s.peers {
		ns := s.nodes[id]
		if ns != nil && !ns.crashed && ns.node != nil {
			out = append(out, id)
		}
	}
	return out
}

func (s *Simulator) quorum() int { return len(s.peers)/2 + 1 }

func armPartitionLeader(s *Simulator) {
	var cycle func()
	cycle = func() {
		lead := s.liveLeader()
		if lead == 0 {
			s.scheduleFault(s.drawDur(100*Millisecond, 300*Millisecond), cycle)
			return
		}
		rest := make([]uint64, 0, len(s.peers)-1)
		for _, id := range s.peers {
			if id != lead {
				rest = append(rest, id)
			}
		}
		s.Partition([]uint64{lead}, rest)
		hold := s.drawDur(400*Millisecond, 900*Millisecond)
		s.scheduleFault(hold, func() {
			s.Heal()
			gap := s.drawDur(300*Millisecond, 700*Millisecond)
			s.scheduleFault(gap, cycle)
		})
	}
	s.scheduleFault(s.drawDur(300*Millisecond, 700*Millisecond), cycle)
}

func armPartitionRandomHalf(s *Simulator) {
	var cycle func()
	cycle = func() {
		live := s.liveNodes()
		if len(live) < 2 {
			s.scheduleFault(s.drawDur(100*Millisecond, 300*Millisecond), cycle)
			return
		}

		maxIso := s.quorum() - 1
		if maxIso < 1 {
			maxIso = 1
		}
		k := 1 + s.rng.Intn(maxIso)
		perm := s.rng.Perm(len(s.peers))
		iso := make([]uint64, 0, k)
		for _, idx := range perm[:k] {
			iso = append(iso, s.peers[idx])
		}
		sort.Slice(iso, func(i, j int) bool { return iso[i] < iso[j] })
		rest := make([]uint64, 0, len(s.peers)-k)
		isoSet := make(map[uint64]bool, k)
		for _, id := range iso {
			isoSet[id] = true
		}
		for _, id := range s.peers {
			if !isoSet[id] {
				rest = append(rest, id)
			}
		}
		s.Partition(iso, rest)
		hold := s.drawDur(400*Millisecond, 900*Millisecond)
		s.scheduleFault(hold, func() {
			s.Heal()
			s.scheduleFault(s.drawDur(300*Millisecond, 700*Millisecond), cycle)
		})
	}
	s.scheduleFault(s.drawDur(300*Millisecond, 700*Millisecond), cycle)
}

func armCrashLeaderLoop(s *Simulator) {
	var cycle func()
	cycle = func() {
		target := s.liveLeader()
		if target == 0 {
			// No leader yet; retry without crashing so we always crash the
			// actual leader (the interesting failover case).
			s.scheduleFault(s.drawDur(100*Millisecond, 300*Millisecond), cycle)
			return
		}
		s.Crash(target)
		down := s.drawDur(300*Millisecond, 700*Millisecond)
		s.scheduleFault(down, func() {
			s.Restart(target)
			gap := s.drawDur(300*Millisecond, 700*Millisecond)
			s.scheduleFault(gap, cycle)
		})
	}
	s.scheduleFault(s.drawDur(300*Millisecond, 700*Millisecond), cycle)
}

func armMixedChaos(s *Simulator) {
	var partitionCycle, crashCycle func()

	partitionCycle = func() {
		lead := s.liveLeader()
		if lead == 0 {
			s.scheduleFault(s.drawDur(100*Millisecond, 300*Millisecond), partitionCycle)
			return
		}
		rest := make([]uint64, 0, len(s.peers)-1)
		for _, id := range s.peers {
			if id != lead {
				rest = append(rest, id)
			}
		}
		s.Partition([]uint64{lead}, rest)
		s.scheduleFault(s.drawDur(300*Millisecond, 700*Millisecond), func() {
			s.Heal()
			// Hand off to a crash cycle after a gap.
			s.scheduleFault(s.drawDur(300*Millisecond, 600*Millisecond), crashCycle)
		})
	}

	crashCycle = func() {
		target := s.liveLeader()
		if target == 0 {
			s.scheduleFault(s.drawDur(100*Millisecond, 300*Millisecond), crashCycle)
			return
		}
		s.Crash(target)
		s.scheduleFault(s.drawDur(300*Millisecond, 700*Millisecond), func() {
			s.Restart(target)

			s.scheduleFault(s.drawDur(300*Millisecond, 600*Millisecond), partitionCycle)
		})
	}

	s.scheduleFault(s.drawDur(300*Millisecond, 700*Millisecond), partitionCycle)
}

func armSnapshotUnderPartition(s *Simulator) {
	var cycle func()
	cycle = func() {
		victim := s.aLiveFollower()
		if victim == 0 {
			s.scheduleFault(s.drawDur(100*Millisecond, 300*Millisecond), cycle)
			return
		}
		rest := make([]uint64, 0, len(s.peers)-1)
		for _, id := range s.peers {
			if id != victim {
				rest = append(rest, id)
			}
		}
		s.Partition([]uint64{victim}, rest)

		hold := s.drawDur(1500*Millisecond, 2500*Millisecond)
		s.scheduleFault(hold, func() {
			s.Heal()

			s.scheduleFault(s.drawDur(500*Millisecond, 1000*Millisecond), cycle)
		})
	}
	s.scheduleFault(s.drawDur(300*Millisecond, 700*Millisecond), cycle)
}

// armMembershipChurn changes the voter set every few hundred milliseconds (3 to 5 voters, removing the
// leader about as often as anyone) while crashing random nodes, partitioning random nodes and dropping
// messages. Snapshots every 16 entries force new voters to join through InstallSnapshot.
func armMembershipChurn(s *Simulator) {
	var churn, crash, isolate func()

	churn = func() {
		s.scheduleFault(s.drawDur(300*Millisecond, 800*Millisecond), churn)
		lead := s.liveLeader()
		if lead == 0 {
			return
		}
		voters := make(map[uint64]bool)
		for _, p := range s.nodes[lead].node.Peers() {
			voters[p] = true
		}
		op := raft.ConfAdd
		var cands []uint64
		for _, p := range s.peers {
			if !voters[p] {
				cands = append(cands, p)
			}
		}
		if len(cands) == 0 || (len(voters) > 3 && s.rng.Intn(2) == 0) {
			op = raft.ConfRemove
			cands = cands[:0]
			for _, p := range s.peers {
				if voters[p] {
					cands = append(cands, p)
				}
			}
		}
		id := cands[s.rng.Intn(len(cands))]
		if _, err := s.nodes[lead].node.ProposeConfChange(op, id); err != nil {
			return
		}
		s.recordControl("confchange", lead, fmt.Sprintf("op=%d id=%d", op, id))
		// Cut the proposer off before the entry can commit, so the next leader may overwrite it.
		if s.rng.Intn(3) == 0 {
			rest := make([]uint64, 0, len(s.peers)-1)
			for _, p := range s.peers {
				if p != lead {
					rest = append(rest, p)
				}
			}
			s.Partition([]uint64{lead}, rest)
			s.scheduleFault(s.drawDur(500*Millisecond, 900*Millisecond), s.Heal)
		}
		// Try to stack a second change on the first; the core must refuse until the first commits.
		if s.rng.Intn(3) == 0 {
			for _, p := range cands {
				if p != id {
					_, _ = s.nodes[lead].node.ProposeConfChange(op, p)
					break
				}
			}
		}
	}

	crash = func() {
		target := s.peers[s.rng.Intn(len(s.peers))]
		s.Crash(target)
		s.scheduleFault(s.drawDur(200*Millisecond, 600*Millisecond), func() {
			s.Restart(target)
			s.scheduleFault(s.drawDur(400*Millisecond, 900*Millisecond), crash)
		})
	}

	isolate = func() {
		victim := s.peers[s.rng.Intn(len(s.peers))]
		rest := make([]uint64, 0, len(s.peers)-1)
		for _, id := range s.peers {
			if id != victim {
				rest = append(rest, id)
			}
		}
		s.Partition([]uint64{victim}, rest)
		s.scheduleFault(s.drawDur(300*Millisecond, 800*Millisecond), func() {
			s.Heal()
			s.scheduleFault(s.drawDur(400*Millisecond, 900*Millisecond), isolate)
		})
	}

	s.scheduleFault(s.drawDur(500*Millisecond, 900*Millisecond), churn)
	s.scheduleFault(s.drawDur(700*Millisecond, 1200*Millisecond), crash)
	s.scheduleFault(s.drawDur(900*Millisecond, 1500*Millisecond), isolate)
}
