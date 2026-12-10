package sim

import (
	"strconv"

	"github.com/iwang-1/parallax-kv/kv"
)

// This file holds the deterministic random draws the workload makes.

func (s *Simulator) genCommand(c *client) kv.Command {
	w := s.cfg.Workload
	key := s.drawKey()
	cmd := kv.Command{ClientID: c.id, Seq: c.seq, Key: key}
	r := s.rng.Float64()
	switch {
	case r < w.PutRatio:
		cmd.Op = kv.OpPut
		cmd.Value = s.valueFor(c)
	case r < w.PutRatio+w.DeleteRatio:
		cmd.Op = kv.OpDelete
	case r < w.PutRatio+w.DeleteRatio+w.CasRatio:
		cmd.Op = kv.OpCAS
		cmd.Value = s.valueFor(c)
		// Expect a stable, likely-mismatching prior value most of the time; occasionally target create-if-absent
		// (nil Expect).
		if s.rng.Float64() < 0.5 {
			cmd.Expect = []byte("v-" + strconv.FormatUint(c.id, 10))
		}
	default:
		cmd.Op = kv.OpGet
	}
	return cmd
}

func (s *Simulator) valueFor(c *client) []byte {
	b := make([]byte, 0, 24)
	b = append(b, "v-"...)
	b = strconv.AppendUint(b, c.id, 10)
	b = append(b, '-')
	b = strconv.AppendUint(b, c.seq, 10)
	return b
}

func (s *Simulator) drawKey() string {
	n := s.cfg.Workload.Keys
	if n <= 1 {
		return "k0"
	}
	return "k" + strconv.Itoa(s.rng.Intn(n))
}

func (s *Simulator) drawThink() VirtualTime {
	lo, hi := s.cfg.Workload.ThinkMin, s.cfg.Workload.ThinkMax
	if hi <= lo {
		if lo > 0 {
			return lo
		}
		return s.cfg.TickEvery
	}
	span := int64(hi - lo)
	return lo + VirtualTime(s.rng.Int63n(span+1))
}

func (s *Simulator) retryTimeout() VirtualTime {
	return VirtualTime(s.cfg.ElectionTicks*4) * s.cfg.TickEvery
}
