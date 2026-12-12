package main

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/iwang-1/parallax-kv/sim"
)

func TestSampledReplayMatchesUnobservedRun(t *testing.T) {
	const name = "crash-leader-loop"
	const duration = 2 * sim.Second
	const seed = 42
	rep, err := capture(name, seed, duration)
	if err != nil {
		t.Fatal(err)
	}
	baseline, err := sim.NewScenario(name, seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := baseline.RunUntil(duration); err != nil {
		t.Fatal(err)
	}
	if rep.Hash != baseline.TraceHash() || len(rep.Frames) != 201 || rep.Frames[200].Done != len(baseline.History().Operations()) {
		t.Fatal("sampling changed the run or omitted completed operations")
	}
	crashed := false
	for i, f := range rep.Frames {
		if len(f.Replicas) != 3 || (i > 0 && f.Done < rep.Frames[i-1].Done) {
			t.Fatalf("bad frame %d", i)
		}
		for _, r := range f.Replicas {
			if r.Applied > r.Commit || r.Commit > r.Last {
				t.Fatalf("bad indexes at frame %d: %+v", i, r)
			}
			if r.Role == "offline" {
				crashed = true
			}
		}
	}
	if !crashed || len(rep.Markers) == 0 {
		t.Fatal("crash is missing from the recording")
	}
	var out bytes.Buffer
	if err := export(&out, []replay{rep}, true); err != nil {
		t.Fatal(err)
	}
	var runs []replay
	if err := json.Unmarshal(out.Bytes(), &runs); err != nil || len(runs) != 1 || runs[0].Hash != rep.Hash {
		t.Fatalf("bad JSON export: %v", err)
	}
	out.Reset()
	if err := export(&out, []replay{rep}, false); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(out.Bytes(), []byte(rep.Hash)) {
		t.Fatal("missing replay data in HTML")
	}
}

func TestRejectUnverifiedRuns(t *testing.T) {
	if _, err := capture("unknown", 0, sim.Second); err == nil {
		t.Fatal("unknown scenario accepted")
	}
	if _, err := capture("mixed-chaos", 0, 0); err == nil {
		t.Fatal("empty history accepted")
	}
}
