// Command replication measures the simulated tradeoff between duplicated
// payloads and completed operations for a fixed number of virtual seconds.
// Run this same file against both checkouts to compare protocols.
package main

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/iwang-1/parallax-kv/sim"
)

func main() {
	fmt.Println("scenario completed delivered_appends delivered_entries delivered_rejections")
	for _, name := range sim.ScenarioNames {
		completed, appends, entries, rejections := 0, 0, 0, 0
		for seed := range uint64(10) {
			s, err := sim.NewScenario(name, seed)
			if err != nil {
				panic(err)
			}
			if err := s.RunUntil(8 * sim.Second); err != nil {
				panic(err)
			}
			completed += len(s.History().Operations())
			for _, e := range s.Trace() {
				if e.Kind != "deliver" {
					continue
				}
				if strings.HasPrefix(e.Detail, "Append ") {
					appends++
					if _, suffix, ok := strings.Cut(e.Detail, " ne="); ok {
						n, err := strconv.Atoi(strings.Fields(suffix)[0])
						if err != nil {
							panic(err)
						}
						entries += n
					}
				} else if strings.HasPrefix(e.Detail, "AppendResp ") && strings.Contains(e.Detail, " rej") {
					rejections++
				}
			}
		}
		fmt.Println(name, completed, appends, entries, rejections)
	}
}
