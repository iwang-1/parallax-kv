# parallax-kv

[![CI](https://github.com/iwang-1/parallax-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/iwang-1/parallax-kv/actions/workflows/ci.yml)
[![golangci-lint](https://img.shields.io/badge/golangci--lint-enabled-brightgreen.svg)](.golangci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

parallax-kv is a replicated key-value store in Go with a from-scratch Raft
core, a durable gRPC runtime, and a deterministic fault simulator. The same
consensus state machine runs under both real I/O and virtual time, so a failed
simulation can be replayed from its scenario and seed.

## Watch a leader lose its quorum

```sh
go run ./cmd/parallax-replay -scenario all -seed 42 > replay.html
```

Open `replay.html` in a browser. At 0.58 seconds in `partition-leader`, node 1
still calls itself leader in term 1. Nodes 2 and 3 have already elected node 2
in term 2. Watch the commit indexes as you move the slider through the partition
and recovery. Only the majority can advance.

![Replay of a partition showing the two terms, node roles and commit indexes](docs/replay.png)

The exporter runs every scenario locally, checks safety invariants and
asks Porcupine to verify each history before writing the page. It needs no
server or JavaScript dependencies. Use `-json` for the same 10 ms samples,
fault markers and full trace hashes in machine-readable form.

## Results at a glance

- **Bounded replication:** a follower 4,096 entries behind caught up in **16
  data rounds instead of 64** with four outstanding batches instead of one.
  Across 70 fault simulations the new leader delivered 63% fewer entry copies
  and completed 9.7% fewer client operations than the prior implementation.
  [Methods, tradeoffs and raw data](benchmarks/PIPELINE.md)
- **Consistency:** 200 seeds × 8 fault scenarios (including membership churn),
  **2,650,504 completed client operations**, all 1,600 histories accepted
  (Porcupine `Ok`, 0 `Unknown`, 0 `Illegal`) and zero invariant failures.
  [CI soak run](https://github.com/iwang-1/parallax-kv/actions/runs/50390015698) ·
  [Earlier 7-scenario soak](CONSISTENCY_REPORT.md)
- **Batched durable writes:** the drive loop proposes queued writes together, so
  they share fsyncs and replication. On one host, 64 clients went from **102 to
  1,408 writes/s (13.8x)** with p99 from 764 ms to **60 ms**; 256 clients reach
  **5,800 writes/s at 59 ms p99**, 0 errors. Fsyncs per write across the cluster
  fell from 2.23 to 0.46. See [W3](benchmarks/RESULTS.md).
- **Log compaction on disk:** every node snapshots its state machine every
  `--snapshot-entries` applied entries and deletes the WAL segments and older
  snapshot files that the snapshot covers. After ~45,000 writes, a node holds
  **1.3 MB on disk instead of 11.5 MB** and recovers in **~0.65 ms instead of
  ~6.7 ms**, with no measurable throughput cost; a follower that falls behind a
  compacted log catches up through `InstallSnapshot` (tested end to end). See
  [W4](benchmarks/RESULTS.md).
- **Online membership change:** add or remove one voter at a time on a live
  cluster (`parallaxctl member add|remove ID`, `parallaxd --join`). The voter
  set lives in the log and in snapshots, so it survives crashes and
  `InstallSnapshot`. A new `membership-churn` scenario changes the voter set
  while crashing, partitioning and dropping messages; the simulator asserts
  that committed configurations agree and differ by one voter. Tests:
  `raft/conf_test.go`, `sim/membership_test.go`, `server/membership_test.go`,
  `e2e/membership_test.go`.
- **Crash path:** CRC32C-framed WAL records, torn-tail truncation, atomic
  snapshot files, and persist-before-send ordering.
- **Honest bug accounting:** the soak found zero consensus bugs. A harness
  failure was traced to an election-safety checker that used a stale
  applied-entry term as a proxy for the node's current term; the checker was
  fixed to read the real Raft term. See
  [docs/BUG_LEDGER.md](docs/BUG_LEDGER.md).

## Architecture

```text
                         real runtime
 parallaxctl / Go client -------------> gRPC KV service
       leader redirects                       |
                                              v
                                      single drive loop
                                    Tick / Step / Ready
                                              |
                         +--------------------+--------------------+
                         |                    |                    |
                         v                    v                    v
                  pure Raft core       KV state machine      peer gRPC
                         |
                         v
              segmented WAL + snapshots
              persist -> send -> apply -> Advance

                       deterministic runtime
 seeded workload + virtual clock + fault network
                         |
                         v
                  the same Raft core
                         |
                         v
       safety invariants + Porcupine histories + replay trace
```

The `/raft` package has no goroutines, wall clock, or I/O. A driver serializes
all inputs and effects through the `Ready`/`Advance` contract:

1. Persist hard state, entries, and snapshots; fsync when `MustSync` is set.
2. Send dependent Raft messages.
3. Apply committed entries and release confirmed reads.
4. Call `Advance`.

That ordering prevents a node from sending a vote or replication promise that
it can forget after a crash. The real `/server` driver uses disk and gRPC; the
`/sim` driver uses a seeded event queue and virtual time.

A newly elected leader also holds reads until it has committed an entry from
its own term: `stepReadIndex` queues `MsgReadIndex` in
`pendingReadIndexMessages`, and `releasePendingReadIndexMessages` drains the
queue once `committedEntryInCurrentTerm` holds (`raft/step.go`). A queued read
is discarded if the leader is deposed first. See
`raft/readindex_gate_test.go`.

## Quickstart

Requirements: Go 1.24 or newer. Generated protobuf files are committed, so
`protoc` is not required.

```sh
git clone https://github.com/iwang-1/parallax-kv.git
cd parallax-kv

go test ./...

mkdir -p bin
go build -o bin/parallaxd ./cmd/parallaxd
go build -o bin/parallaxctl ./cmd/parallaxctl
```

Start a local three-node cluster:

```sh
PEERS="1=localhost:7101,2=localhost:7102,3=localhost:7103"
CLIENTS="1=localhost:8101,2=localhost:8102,3=localhost:8103"
DATA_DIR="$(mktemp -d)"

for id in 1 2 3; do
  ./bin/parallaxd \
    --id "$id" \
    --peers "$PEERS" \
    --client-peers "$CLIENTS" \
    --data-dir "$DATA_DIR/node-$id" \
    --listen "localhost:$((8100 + id))" \
    >"$DATA_DIR/node-$id.log" 2>&1 &
done

sleep 3
```

The client follows leader redirects automatically:

```sh
CLUSTER="localhost:8101,localhost:8102,localhost:8103"

./bin/parallaxctl --cluster "$CLUSTER" put account:42 active
./bin/parallaxctl --cluster "$CLUSTER" get account:42
./bin/parallaxctl --cluster "$CLUSTER" cas account:42 active suspended
./bin/parallaxctl --cluster "$CLUSTER" del account:42
```

`cas --create KEY VALUE` writes only if the key is absent. `--timeout` (default
5s) bounds each command and goes before the subcommand, like `--cluster`. Go
programs can use the same leader-following client from [`client/`](client/):
`Dial`, then `Get`, `Put`, `Delete`, `Cas` and `Reconfigure`.

To grow a cluster, list the new node in every node's `--peers` from the start,
start the initial nodes with `--members 1,2,3`, start the new one with `--join`,
then run `parallaxctl member add 4`.

Other `parallaxd` flags (defaults in parentheses):

| Flag | Meaning |
|---|---|
| `--members` | Initial voter IDs (every ID in `--peers`) |
| `--tick-ms` | Length of one Raft tick (20) |
| `--heartbeat-ticks` | Leader heartbeat interval (5) |
| `--election-ticks` | Base election timeout (50) |
| `--append-entries` | Max entries per AppendEntries, 0 = unlimited (128) |
| `--append-window` | Outstanding data batches per follower, 1 = stop and wait (4) |
| `--snapshot-entries` | Snapshot and compact every N applied entries, 0 disables (10000) |
| `--wal-segment-bytes` | WAL segment size, 0 = 16 MiB (0) |

## Correctness evidence

For a focused check of the simulator itself, run the verdict and leader-completeness regressions:

```sh
go test ./sim -run '^(TestLinearizabilityVerdictMapping|TestLeaderCompleteness.*)$' -v
```

The [verdict test](sim/linearizability_verdict_test.go) checks how a timeout or violation reaches the caller. The [leader-completeness fixtures](sim/leader_completeness_test.go) exercise missing entries, conflicting entries and entries covered by snapshots.

The deterministic simulator runs a three-node cluster with concurrent
Get/Put/Delete/CAS workloads while injecting leader partitions, minority
partitions, crash/restart loops, 30% message loss, duplication and delay,
mixed faults, snapshot catch-up after a partition, and membership churn.

After every simulated step it checks election safety. It also checks log
matching, leader completeness, and applied-prefix agreement whenever any
node's observed state changed since the last step; an exactly-unchanged step
is skipped as redundant, keyed in part on a storage generation counter that
advances on every successful mutation (`invariants.structuralChanged` in
`sim/invariants.go`).

At the end of each run, Porcupine searches the observed operation history for
a legal single-copy execution. Every failure includes a scenario and seed:

```sh
go test ./sim -run 'TestScenarioReplay$' \
  -scenario=mixed-chaos -seed=0x1234 -count=1 -v
```

The main local/CI gates are:

```sh
go test ./... -race -count=1 \
  -skip 'TestScenario(Soak|Determinism)$'

go test ./sim -run 'TestScenarioDeterminism$' \
  -det-lo=0 -det-hi=10 -count=1 -v

go test ./sim -run 'TestScenarioSoak$' -timeout 10m \
  -soak-lo=0 -soak-hi=25 -count=1 -v
```

The earlier 7-scenario 200-seed result, exact batch counts, checker semantics,
and non-vacuity statement are in
[CONSISTENCY_REPORT.md](CONSISTENCY_REPORT.md). This is strong empirical
evidence under a defined fault model, not a formal proof.

## Durable benchmark

Batching lets queued writes share one disk flush. Both versions ran on one host
(Apple M3 Max, 3.96 ms fsync p50) with three `parallaxd` processes on localhost,
15 s per run, 3 runs per cell, medians, 0 errors in every measured run.

![Bar chart, log scale: with 256 clients, batching raises durable writes from 92 to 5,800 per second](docs/benchmark.svg)

| Closed-loop clients | before: writes/s | before: p99 | after: writes/s | after: p99 |
|---:|---:|---:|---:|---:|
| 1   | 76.9  | 17.6 ms  | 76.8    | 18.0 ms |
| 8   | 108.3 | 127 ms   | 200.1   | 58.7 ms |
| 64  | 102.0 | 764 ms   | **1,407.7** | **60.3 ms** |
| 256 | 91.9  | 4,458 ms | **5,800.3** | **59.1 ms** |

The "before, 256 clients" cell has 2 valid runs. These runs predate the
replication window described above. Method, caveats, raw output and the earlier
Linux measurements are in [benchmarks/RESULTS.md](benchmarks/RESULTS.md) and
[`benchmarks/raw/`](benchmarks/raw/). Redraw the chart with
`python3 scripts/plot.py`. Numbers are host-specific; CI only smoke-tests the
three-node path. `--unsafe-no-fsync` exists only to measure the cost of
durability and can lose acknowledged writes.

To load a running cluster yourself:

```sh
go run ./cmd/parallax-bench --cluster "$CLUSTER" --workload write --clients 64
```

`--workload` is `write` or `read`; `--duration` (30s), `--warmup` (5s),
`--keyspace` (1000) and `--smoke` (short run, no numbers) are also available.
The other measurement tools are `go run scripts/fsync_probe.go` (fsync latency),
`go run ./scripts/recoverytime -dir <node data dir>` (restart recovery time) and
`go run ./scripts/replication` (simulated replication traffic per scenario).

## Design boundaries

- This is one Raft group; there is no sharding. Membership changes are
  single-server only, there is no learner stage (a new voter counts toward
  quorum before it has caught up), and `--peers` is a static address book that
  must already list a node before it can join.
- The leader tracks up to four unacknowledged data batches per follower by
  default. It persists entries before sending them. Window size limits batch
  count, not bytes. Large values can still exceed gRPC message limits.
- Snapshots are whole-state: the state machine is serialized in full every
  `--snapshot-entries` applied entries (default 10,000), on the drive loop,
  which pauses that node for the length of the serialization.
- `InstallSnapshot` sends the complete snapshot in one message; chunked
  snapshot streaming is not implemented.
- The gRPC runtime has no TLS, authentication, admission control, or
  operational control plane.
- Porcupine's search is bounded to 20 s per history. The current harness
  fails a run on `Illegal` and also on `Unknown`
  (`Simulator.linearizabilityVerdictError`), and logs the
  `Ok`/`Unknown`/`Illegal` split for each soak batch. The original July 200-seed
  artifact predates that verdict tracking, so it supports "zero `Illegal`
  verdicts" and not a per-verdict breakdown.
- Benchmarks are single-host localhost measurements, not multi-region or
  sharded-database results.

The rationale and tradeoffs behind PreVote, Figure-8, ReadIndex, group commit,
simulation, and snapshots are documented in
[docs/DESIGN_NOTES.md](docs/DESIGN_NOTES.md).

## Repository map

| Path | Responsibility |
|---|---|
| `raft/` | Pure deterministic Raft state machine |
| `client/` | Leader-following Go client |
| `proto/` | gRPC service and message definitions |
| `server/` | Real-time drive loop and client gRPC service |
| `transport/grpc/` | Peer message transport |
| `storage/disk/` | Segmented WAL, recovery, and snapshot files |
| `kv/` | Replicated KV state machine and session deduplication |
| `sim/` | Virtual clock, network, faults, invariants, and Porcupine adapter |
| `cmd/` | Server, CLI client, benchmark and offline replay exporter |
| `e2e/` | Real-process leader-failover and membership tests |
| `benchmarks/` | Methodology and committed raw measurements |
| `scripts/` | Measurement tools and the chart script |

License: [MIT](LICENSE)
