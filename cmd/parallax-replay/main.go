// Command parallax-replay exports a verified simulator run as an offline HTML
// timeline or JSON. Sampling uses the same event queue as the test corpus.
package main

import (
	_ "embed"
	"encoding/json"
	"flag"
	"fmt"
	"html/template"
	"io"
	"os"
	"strings"

	"github.com/iwang-1/parallax-kv/sim"
)

//go:embed replay.html
var page string

const sample = 10 * sim.Millisecond

type frame struct {
	Replicas []sim.ReplicaView
	Done     int
}

type marker struct {
	Frame  int
	Kind   string
	Detail string
}

type replay struct {
	Scenario string
	Seed     string // keep all 64 bits in JavaScript
	StepMS   int
	Hash     string
	Frames   []frame
	Markers  []marker
}

func capture(name string, seed uint64, duration sim.VirtualTime) (replay, error) {
	s, err := sim.NewScenario(name, seed)
	if err != nil {
		return replay{}, err
	}
	rep := replay{Scenario: name, Seed: fmt.Sprintf("0x%x", seed), StepMS: int(sample / sim.Millisecond), Markers: []marker{}}
	for at := sim.VirtualTime(0); at <= duration; at += sample {
		if err := s.RunUntil(at); err != nil {
			return replay{}, err
		}
		nodes, err := s.Replicas()
		if err != nil {
			return replay{}, err
		}
		rep.Frames = append(rep.Frames, frame{Replicas: nodes})
	}
	ops := s.History().Operations()
	if len(ops) == 0 {
		return replay{}, fmt.Errorf("%s: no completed operations", name)
	}
	if err := s.CheckLinearizability(); err != nil {
		return replay{}, err
	}
	// Operations are recorded in completion order, including ties.
	done := 0
	for i := range rep.Frames {
		for done < len(ops) && ops[done].Return <= int64(i)*int64(sample) {
			done++
		}
		rep.Frames[i].Done = done
	}
	for _, e := range s.Trace() {
		detail := e.Detail
		switch e.Kind {
		case "crash", "restart":
			detail = fmt.Sprintf("node %d", e.Node)
		case "partition", "heal":
		default:
			continue
		}
		rep.Markers = append(rep.Markers, marker{Frame: int((e.At + sample - 1) / sample), Kind: e.Kind, Detail: detail})
	}
	rep.Hash = s.TraceHash()
	return rep, nil
}

func export(out io.Writer, runs []replay, asJSON bool) error {
	if asJSON {
		return json.NewEncoder(out).Encode(runs)
	}
	t, err := template.New("replay").Parse(page)
	if err != nil {
		return err
	}
	return t.Execute(out, runs)
}

func run() error {
	name := flag.String("scenario", "partition-leader", "all or one of: "+strings.Join(sim.ScenarioNames, ", "))
	seed := flag.Uint64("seed", 42, "deterministic simulator seed")
	asJSON := flag.Bool("json", false, "emit machine-readable frames instead of HTML")
	flag.Parse()
	names := []string{*name}
	if *name == "all" {
		names = sim.ScenarioNames
	}
	var runs []replay
	for _, n := range names {
		rep, err := capture(n, *seed, 8*sim.Second)
		if err != nil {
			return err
		}
		runs = append(runs, rep)
	}
	return export(os.Stdout, runs, *asJSON)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "parallax-replay:", err)
		os.Exit(1)
	}
}
