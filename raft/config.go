package raft

import (
	"errors"
	"math/rand"
)

// Config parameterizes a Node.
type Config struct {
	// ID is this node's ID.
	ID uint64
	// Peers is the initial voter set, including ID. Empty starts a node that joins an existing cluster: it
	// stays a non-voter until a replicated configuration entry or snapshot names it. Once the log or a
	// snapshot holds a configuration, that overrides Peers.
	Peers []uint64
	// ElectionTicks is the base election timeout in ticks.
	ElectionTicks int
	// HeartbeatTicks is the leader's heartbeat interval in ticks.
	HeartbeatTicks int
	// MaxEntriesPerAppend caps the entries carried by one MsgAppend.
	// 0 means no limit.
	MaxEntriesPerAppend int
	// MaxInflightAppends bounds outstanding data batches per follower.
	// Zero selects four. One sends a single batch per acknowledgement.
	MaxInflightAppends int
	// PreVote enables the PreVote phase: a would-be candidate first probes a quorum without incrementing
	// terms, so a node rejoining from a partition with an inflated term cannot depose a healthy leader.
	PreVote bool
	// Rand is the sole source of randomness.
	Rand *rand.Rand
}

func (c *Config) validate() error {
	switch {
	case c.ID == 0:
		return errors.New("raft: Config.ID must be positive")
	case c.ElectionTicks <= c.HeartbeatTicks:
		return errors.New("raft: ElectionTicks must exceed HeartbeatTicks")
	case c.HeartbeatTicks <= 0:
		return errors.New("raft: HeartbeatTicks must be positive")
	case c.MaxInflightAppends < 0 || c.MaxEntriesPerAppend < 0:
		return errors.New("raft: append limits cannot be negative")
	case c.Rand == nil:
		return errors.New("raft: Config.Rand is required")
	}
	found := false
	seen := make(map[uint64]struct{}, len(c.Peers))
	for _, p := range c.Peers {
		if p == 0 {
			return errors.New("raft: peer IDs must be positive")
		}
		if _, ok := seen[p]; ok {
			return errors.New("raft: peer IDs must be unique")
		}
		seen[p] = struct{}{}
		if p == c.ID {
			found = true
		}
	}
	if !found && len(c.Peers) > 0 {
		return errors.New("raft: Config.Peers must include Config.ID")
	}
	return nil
}
