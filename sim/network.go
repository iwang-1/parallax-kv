package sim

import (
	"math/rand"

	"github.com/iwang-1/parallax-kv/raft"
)

type network struct {
	cfg NetworkConfig
	rng *rand.Rand

	// Partition assigns each node to a partition group.
	partition map[uint64]int

	hook MessageHook
}

func newNetwork(cfg NetworkConfig, rng *rand.Rand) *network {
	return &network{cfg: cfg, rng: rng}
}

func (n *network) connected(from, to uint64) bool {
	if n.partition == nil {
		return true
	}
	return n.partition[from] == n.partition[to]
}

func (n *network) setPartition(groups [][]uint64) {
	if len(groups) == 0 {
		n.partition = nil
		return
	}
	p := make(map[uint64]int)
	for gi, g := range groups {
		for _, id := range g {
			p[id] = gi + 1
		}
	}
	n.partition = p
}

func (n *network) heal() { n.partition = nil }

type delivery struct {
	deliver   bool
	delay     VirtualTime
	duplicate bool
	dupDelay  VirtualTime
}

func (n *network) route(from, to uint64, m raft.Message) delivery {
	if !n.connected(from, to) {
		return delivery{deliver: false}
	}

	d := delivery{deliver: true}
	if n.cfg.DropRate > 0 && n.rng.Float64() < n.cfg.DropRate {
		d.deliver = false
	}
	d.delay = n.drawDelay()
	if n.cfg.DupRate > 0 && n.rng.Float64() < n.cfg.DupRate {
		d.duplicate = true
		d.dupDelay = n.drawDelay()
	}

	// Scenario hook runs last and can override the distributions.
	if n.hook != nil {
		v := n.hook(from, to, m)
		if v.Drop {
			d.deliver = false
			d.duplicate = false
		}
		if v.Duplicate {
			// A hook may force a duplicate even when the distribution did
			// not; give it the same delay as the primary if none was drawn.
			if !d.duplicate {
				d.duplicate = true
				d.dupDelay = d.delay
			}
		}
		d.delay += v.ExtraDelay
		if d.duplicate {
			d.dupDelay += v.ExtraDelay
		}
	}
	return d
}

func (n *network) drawDelay() VirtualTime {
	if n.cfg.DelayMax <= n.cfg.DelayMin {
		return n.cfg.DelayMin
	}
	span := int64(n.cfg.DelayMax - n.cfg.DelayMin)
	return n.cfg.DelayMin + VirtualTime(n.rng.Int63n(span+1))
}
