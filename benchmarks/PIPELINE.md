# What changes with a bounded replication window?

The leader tracks the inclusive end index of each outstanding **data** batch per
follower. It keeps at most four by default, with up to 128 entries each in
`parallaxd`. The pure Go library has the same default window and leaves batch size
uncapped unless configured. Metadata-only probes and commit messages carry no
entries. These bounds describe tracked batches, not total bytes on the wire.
An old transmission may still be in the network after a retry.

## Ordered catch-up

```sh
go test ./raft -run '^TestPipeline' -count=1 -v
```

[The experiment](../raft/pipeline_test.go) leaves node 3 behind while nodes 1
and 2 commit 4,096 entries. An empty probe establishes the gap. Each subsequent
round delivers the data window in order before returning any acknowledgements.

| Window | Entries per batch | Data rounds | Entries delivered |
|---:|---:|---:|---:|
| 1 | 64 | 64 | 4,096 |
| 2 | 64 | 32 | 4,096 |
| 4 | 64 | 16 | 4,096 |
| 8 | 64 | 8 | 4,096 |
| 16 | 64 | 4 | 4,096 |

This isolates protocol rounds. The control is the same implementation with
window 1. It measures neither wall-clock throughput nor a previous release.
The production transport may group multiple messages into one gRPC request.

## Loss and reordering

The [comparison driver](../scripts/replication/main.go) runs seeds 0–9 across
seven scenarios for eight virtual seconds each. It counts recorded delivery
events, including duplicates and empty appends. “Entries” sums the lengths of
the delivered append payloads. These are neither unique entries nor bytes.
The two revisions use the same seed set and scenario definitions. Changes to
the message sequence also change the draws from the shared random stream,
so individual drop events and fault timing may differ.

| Metric over 70 simulations | [Prior code, 7cc2cc4](raw/pipeline-old.txt) | [Window 4](raw/pipeline-new.txt) |
|---|---:|---:|
| Completed client operations | 145,265 | 131,173 |
| Delivered AppendEntries messages | 445,187 | 479,256 |
| Entries carried | 1,603,624 | 593,612 |
| Delivered rejections | 116 | 134,122 |

The window reduced delivered entry copies by **63.0%**. Completed operations
fell **9.7%**. The old leader repeatedly sent the entire unacknowledged suffix,
which helped a lost or out-of-order batch repair itself. With disjoint batches,
a later one may arrive first and trigger a rejection. Empty probes and retries
are visible in the message counts. The effect is strongest under message loss
and reordering. On the leader-partition scenario, completions went from 8,489
to 8,524. Tune `--append-window` and `--append-entries` for the network and
payload. These counts do not establish a speedup on a real network.

To reproduce the two rows of raw data without switching the current checkout:

```sh
driver="$PWD/scripts/replication/main.go"
old=$(mktemp -d)
git archive 7cc2cc4 | tar -xf - -C "$old"
(cd "$old" && go run "$driver") | diff - benchmarks/raw/pipeline-old.txt
go run ./scripts/replication | diff - benchmarks/raw/pipeline-new.txt
```

## Correctness

Four batches covered 200 seeds × 7 scenarios. Every history completed at least
one operation. All **1,400** verdicts were `Ok`, with zero `Illegal`, zero
`Unknown`, and zero invariant violations over **2,542,540 completed operations**.
[Raw summaries](raw/pipeline-soak.txt) include each batch's operation count.
The [earlier consistency report](../CONSISTENCY_REPORT.md) describes a separate run.

```sh
for lo in 0 50 100 150; do
  go test ./sim -run '^TestScenarioSoak$' -count=1 -v -timeout 80m \
    -soak-lo="$lo" -soak-hi="$((lo + 50))"
done
go test ./sim -run '^TestScenarioDeterminism$' -count=1 -det-lo=0 -det-hi=10
```

The determinism gate checks each scenario twice for each of ten seeds. The
simulator uses virtual time and memory storage. The separate race-enabled
suite exercises real gRPC, local disk, snapshots and three-process failover.
