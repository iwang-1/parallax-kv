# Design notes

This document explains the implemented design and the tradeoffs behind
each non-obvious choice. parallax-kv is a single replicated state
machine: one static Raft group, one leader, and one ordered log. It does not
implement sharding.

## 1. One pure core, two drivers

`raft.Node` is a deterministic state machine. Its public loop is:

```text
Tick() or Step(input)
        |
        v
Ready() -> persist -> send -> apply/read -> Advance()
```

The core contains no goroutines, wall-clock reads, network calls, or disk I/O.
Peers are iterated in sorted order, and election randomness comes from an
injected `*rand.Rand`. These constraints let two drivers reuse the exact same
consensus implementation:

- `sim/` owns virtual time, a seeded event queue, a fault-injecting network,
  in-memory storage, workload generation, and correctness checks.
- `server/` owns a real ticker, gRPC, the disk WAL, the KV state machine, and
  client waiters.

The production drive loop serializes every tick, peer message, and client
request through one goroutine because `raft.Node` is intentionally not
concurrency-safe. Keeping scheduling outside the core makes the simulator a
pure function of `(scenario, seed)` and keeps race-prone coordination out of
the consensus algorithm.

### Why `Ready` instead of channels?

A channel-based core would put goroutine scheduling inside the algorithm and
make exact replay dependent on the Go runtime. `Ready` exposes effects as
data. The driver chooses how to perform them while preserving one
safety-critical order:

1. Persist `HardState`, new entries, and any snapshot. Call `Sync` when
   `Ready.MustSync` is true.
2. Send outbound messages.
3. Apply the snapshot and committed entries; release `ReadState`s only after
   their index is applied.
4. Acknowledge the batch with `Advance(PersistAck{})`.

`MustSync` is true for term/vote changes, entries, and snapshots. A
commit-index-only update need not force an immediate fsync for Raft safety.
`PersistAck` is a struct so the API can later add partial acknowledgements
without changing every driver call site.

## 2. Election safety and PreVote

Election timeouts are randomized in
`[ElectionTicks, 2 * ElectionTicks)`. A candidate must have an
at-least-as-up-to-date log, and a node persists its term and vote before its
vote response is sent.

PreVote is enabled in the real runtime. A timeout first asks whether a quorum
would support an election in `term + 1`; the probe does not change any node's
term. This prevents a partitioned node from repeatedly increasing its term
and then disrupting a healthy leader when it rejoins.

The implementation also rejects a vote or pre-vote while a follower is still
hearing from a leader and its election timer has not expired. This is leader
stickiness for election disruption control, not the clock-based lease used
for reads.

Tradeoff: PreVote adds one message round before a real election, increasing
failover latency slightly. It buys much better stability when stale or
partitioned nodes rejoin.

Focused evidence:

- `TestPreVoteDoesNotBumpTerm`
- `TestPreVoteRejectsPartitionedNode`
- `TestLeaderReelectionAfterPartition`
- `TestElectionSafetyOneLeaderPerTerm`

## 3. Replication and the Figure-8 rule

The leader tracks `Match` and `Next` for each follower. An AppendEntries
rejection carries a conflict index and term so the leader can skip over an
incompatible suffix instead of backing up one entry per round trip.

The send cursor can advance speculatively while `Match` remains fixed. The
leader stores one end index per outstanding data batch. A cumulative ACK
frees every covered slot, and a follower behind the commit index gets more
data immediately. A rejection above the confirmed prefix cancels the window
and backs up using the conflict hint. The initial probe is limited to one
batch until a prefix is confirmed.

After a heartbeat response, an idle leader probes the end of the outstanding
window with an empty append. A lost ACK becomes a new cumulative ACK. A lost
batch produces a rejection that restarts the send. If compaction removed the
prefix, the leader sends a snapshot and waits for confirmation, retrying
on contact. No speculative index counts toward a commit. See the
[loss, reordering and snapshot tests](../raft/pipeline_test.go).

The commit index is the highest index replicated on a quorum, but only if the
entry at that index belongs to the leader's current term. This is the Raft
Figure-8 restriction. Counting replicas alone is unsafe for an older-term
entry because that entry can still be replaced by a later leader. Each new
leader appends a current-term no-op; once that no-op reaches a quorum, earlier
entries become committed indirectly.

Focused evidence:

- `TestFigure8CommitRule`
- `TestCommitAdvancesByMedianMatch`
- `TestAppendConflictBacktracking`
- `TestTermBasedBacktracking`

## 4. Linearizable reads: ReadIndex, not read leases

A Get does not append to the log. The leader:

1. Records the current commit index with a unique request context.
2. Sends that context on heartbeats.
3. Waits for a quorum to acknowledge the heartbeat.
4. Returns a `ReadState` to the driver.
5. Serves the read only after the local applied index reaches the confirmed
   index.

The quorum round trip confirms that the node is still the leader before it
serves local state. If it loses leadership first, both the Raft read state and
the server's waiter are discarded.

The full Raft ReadIndex protocol also requires a newly elected leader to know
that it has committed an entry in its current term before serving a read. That
gate is implemented. `becomeLeader` appends the current-term no-op, and
`stepReadIndex` does not start quorum confirmation while
`committedEntryInCurrentTerm` is false: the request is parked in
`pendingReadIndexMessages`, and `maybeCommit` calls
`releasePendingReadIndexMessages` once the no-op commits. `reset` clears the
queue, so a request still behind the gate cannot survive into a later term.

A lease read would be faster because it could avoid that quorum exchange, but
its safety depends on bounded clock drift and timing assumptions. ReadIndex
keeps the safety argument in terms of quorum intersection and message order,
which also maps cleanly onto a virtual-time simulator.

Tradeoff: ReadIndex adds a quorum round trip to an otherwise local read.
Pending requests are queued, and confirmation of a later context releases
earlier requests too, but there is no follower-read path.

Focused evidence:

- `TestReadIndexQuorumConfirm`
- `TestReadIndexNotReleasedAfterLeadershipLoss`
- `TestReadIndexOnFollowerRejected`
- `TestReadIndexWaitsForCurrentTermCommit`
- `TestReadIndexReleasedAfterCurrentTermCommit`
- `TestQueuedReadIndexDroppedAfterLeadershipLoss`
- `TestQueuedReadIndexReleaseReadyOrdersPersistenceBeforeHeartbeat`

## 5. Client retries and exactly-once apply

The client tries its last-known leader first, follows redirect hints, and
round-robins after hard RPC errors. Every mutation carries
`(clientID, sequence)`, and retries reuse the same pair.

The replicated state machine stores, per client, the highest sequence and its
result:

- equal sequence: return the cached result without reapplying;
- lower sequence: reject it as stale;
- higher sequence: execute and advance the session.

This is exactly-once **apply** for clients that issue at most one mutation at a
time. It is not exactly-once network delivery. The session table is part of
the replicated state and snapshot payload, so deduplication survives
compaction and restore.

CAS compares value bytes rather than a separate version token. A nil expected
value means create-if-absent; a non-nil value means compare against that exact
value.

Tradeoffs:

- One in-flight mutation per client keeps sequence handling simple.
- Session state grows with the number of client IDs; there is no session
  expiry protocol.
- Exactly-once apply depends on retaining session state in snapshots.

Focused evidence:

- `TestDedupReplay`
- `TestDedupSurvivesSnapshotRestore`
- `TestExactlyOnceRetry`

## 6. WAL, group commit, and recovery

The disk store is a logical redo log. The active segment rotates on the next
`Sync` after reaching 16 MiB. Each record is:

```text
[payload length: uint32][CRC32C: uint32][payload]
```

Entry records install an entry at its index and implicitly truncate a
conflicting suffix during replay. Hard-state records replace the durable
term, vote, and commit index.

`AppendEntries` and `SetHardState` buffer framed records in memory. `Sync`
writes the full buffer and performs one fsync for the entire `Ready` batch.
This is the group-commit boundary: one barrier covers every record already in
that batch, and no proposal is acknowledged before it succeeds.

The production drive loop fills those batches deliberately. After it takes one
input (a client request or a peer message), it also takes every input that is
already queued, up to 256, before it drains. Consecutive client writes among
them are stepped into the core as **one** `MsgPropose` carrying all their
entries. Two things follow:

- Every node pays one fsync per drained `Ready`, not one per input, so writes
  that arrive together share a durability barrier on the leader and on each
  follower.
- The leader divides a group across the available per-follower window. An
  earlier version stepped each write as its own `MsgPropose`; because the leader
  only advances a follower's `Next` on acknowledgement, each of those proposals
  re-sent every unacknowledged entry, so a burst of `n` writes produced `n`
  appends per follower carrying O(n²) entries in total. At 256 clients that
  overflowed the transport's per-peer queue, which drops a full batch, so
  heartbeats were lost and followers started elections. Proposing the group as
  one message removed those failures; the benchmark rows in
  [`benchmarks/RESULTS.md`](../benchmarks/RESULTS.md) were measured with it.

Ordering is unchanged. Inputs are stepped in arrival order: held writes are
proposed before any peer message or read request that arrived after them is
stepped. `drain` still persists every record of a `Ready` before sending any of
its messages, and a write is acknowledged only after it commits and applies.
`server.TestConcurrentWritesShareFsyncs` checks the batching: 256 concurrent
writes on an in-process three-node cluster must take fewer WAL fsyncs than
writes across the whole cluster. The pre-batching loop needed 570 (2.23 per
write) in that test and fails it; the batched loop needed 118 (0.46 per
write).

Recovery scans segments in order. A partial header, short payload, invalid
length, or CRC mismatch marks a torn tail. The active segment is truncated to
the last valid frame, and later segments are discarded because records after
the first tear cannot belong to the durable prefix.

The ordering argument is more important than the file format:

```text
durable term/vote/log -> dependent network message -> client-visible apply
```

Sending first would allow a crash to erase a vote or log promise that another
node already relied on.

### What the benchmark says

The measured 4 KiB fsync p50 was approximately 0.89 ms. Measured throughput
rises with concurrency to the C=8 knee:

| Clients | Durable writes/s | p99 |
|---:|---:|---:|
| 1 | 138 | 7.8 ms |
| 8 | 272 | 41 ms |
| 64 | 279 | 352 ms |
| 256 | 285 | 991 ms |

C=8 is the useful knee. More clients do not materially improve throughput;
they wait longer behind the same serialized log and fsync path. The unsafe
no-fsync mode is a benchmark control only and can lose acknowledged writes.

Focused evidence:

- `TestNodeReadyPersistThenApply`
- `TestNodeMustSyncSemantics`
- `TestAppendSyncReopen`
- `TestTornTailPartialRecord`
- `TestTornTailCorruptCRC`
- `TestClusterFailoverNoAckedWriteLoss`

## 7. Deterministic simulation

The simulator is a single-goroutine discrete-event system. It owns:

- a virtual clock;
- a stable event queue;
- one seeded RNG;
- node ticks and restart;
- delay, loss, duplication, and partitions;
- client invocation/response timestamps; and
- a canonical trace hash.

There is no wall clock on the simulation path. Every randomized timing choice
draws from the run RNG, and stable peer iteration removes Go map-order
nondeterminism. CI double-runs every scenario over fixed seeds and compares
trace hashes and completed-operation counts.

The seven soak scenarios are:

1. `partition-leader`
2. `partition-random-half`
3. `crash-leader-loop`
4. `30pct-loss`
5. `dup+delay`
6. `mixed-chaos`
7. `snapshot-under-partition`

Structural faults preserve a quorum over time so the workload can keep making
progress. Each run uses a three-node cluster, six clients, four contended
keys, and an 8-second virtual-time workload containing Get, Put, Delete, and
CAS.

## 8. Two layers of correctness checking

### Per-step Raft invariants

The simulator checks:

- **Election safety:** at most one observed leader for a real Raft term.
- **Log matching:** equal `(index, term)` entries carry identical commands.
- **Leader completeness:** the highest-term leader does not conflict with an
  entry already observed committed.
- **Applied-prefix agreement:** replicas never apply different commands at
  the same index.

Election safety is evaluated on every event. The three structural checks are
evaluated on every event whose observed state differs from the previous one:
`structuralChanged` compares applied index, applied-entry count, storage
generation, durable-commit event count, crash state, and leadership/term per
node, and skips only an exactly-identical step. The generation counter advances
on every successful storage mutation, so a same-length log rewrite cannot be
skipped.

### End-of-run client history

The harness records call and return virtual times for completed operations.
Operations with no response remain pending and are modeled as either having
taken effect or not taken effect. Porcupine then searches for a legal
linearization of the sequential KV specification. Histories are partitioned
by key because linearizability is local to each independent object.

The Porcupine search is bounded to 20 seconds per history:

- `Ok`: a legal linearization was found.
- `Illegal`: no legal linearization exists; the run fails with a replay
  command.
- `Unknown`: the bounded search timed out. This is inconclusive rather than a
  violation, and the current harness fails the run on it too, so an
  inconclusive search can never be silently counted as a pass
  (`TestLinearizabilityVerdictMapping` pins the three verdicts to distinct
  outcomes).

The soak batch line now logs `Ok=`/`Unknown=`/`Illegal=` counts. The committed
200-seed artifact predates that logging, so the result it supports is **zero
`Illegal` verdicts**, not a per-verdict breakdown and not a proof-like `Ok` for
every history. See [`CONSISTENCY_REPORT.md`](../CONSISTENCY_REPORT.md).

### Non-vacuity

The completed 200-seed soak executed 1,400 scenario runs and recorded
2,914,245 completed client operations. That makes the overall result
non-empty by a wide margin. Smoke and fixed-regression tests additionally
fail any individual scenario run that completes zero operations; the
fresh-seed soak currently stores aggregate batch counts rather than a
per-run minimum.

## 9. The checker-precision incident

The bug ledger records zero consensus bugs. During nemesis bring-up, the
election-safety checker reported two leaders in one term. Investigation showed
that the nodes led different terms, which is legal during a partition.

The checker had keyed election safety on the term of a leader's last applied
entry. That value can lag the node's current term immediately after an
election, so an old leader and a new leader were assigned the same stale term.
The fix exposed `raft.Node.Term()` and keyed the invariant on the actual Raft
term.

This was a checker-precision bug, not a Raft bug. The distinction matters:
the invariant was strengthened to measure the property it claimed to measure;
the consensus algorithm was not changed to silence the failure.

## 10. Snapshots and compaction

Snapshot policy stays outside the pure core:

- The KV state machine serializes keys, versions, sessions, and cached results
  in deterministic order.
- Both the simulator and the production `/server` drive loop create a snapshot
  after `SnapshotEntries` newly applied entries and apply it to storage, which
  truncates the covered in-memory log prefix. The server does this between
  Readys on the drive loop, so the snapshot is exactly the state after applying
  entry `applied`.
- `disk.Storage.CompactWAL` then reclaims disk: it deletes the prefix of WAL
  segments whose entries are all covered by the snapshot (never the active
  segment), and all but the two newest snapshot files. Two records besides
  entries live in segments. The hard state is re-appended to the active segment
  and fsynced first, so the newest term and vote survive (without that, a
  restarted node came back with term 0 and no vote, which could let it vote
  twice in one term; `TestCompactWALRemovesCoveredSegmentsAndRecovers` checks
  this). And a snapshot that conflicted with the local log depends on a WAL
  truncation marker, so `CompactWAL` does nothing while the newest snapshot is
  of that kind. Recovery treats a gap after the snapshot index as a torn log,
  which is why only a fully covered prefix is ever deleted.
- A follower that installs a snapshot from the leader runs `CompactWAL` right
  after, so it reclaims its own old segments and snapshot files too.
- A restart restores the snapshot before applying the remaining committed
  suffix.
- If a follower's `Next` index falls below the leader's compacted prefix,
  replication switches from AppendEntries to `InstallSnapshot`.
- Disk snapshots use a framed CRC, temporary file, file fsync, rename, and
  parent-directory fsync. Recovery chooses the newest intact snapshot.

The `snapshot-under-partition` scenario isolates a follower long enough for
the majority to compact past it, then heals the partition and forces
leader-to-follower snapshot catch-up.

### Deliberate scope limits

- Snapshots serialize the whole state machine on the drive loop, so a node
  pauses for that long every `SnapshotEntries` entries; there is no
  incremental or background snapshotting.
- A snapshot is sent as one Raft message. Chunked snapshot streaming,
  resumable transfer, flow control, and per-chunk verification are not
  implemented.

## 11. RPC boundary

Peer transport is a single gRPC `Step` endpoint carrying batches of Raft
messages. Responses in the Raft protocol are ordinary messages sent through
the same path, not gRPC return values. This avoids smuggling RPC request/return
ordering into an asynchronous consensus protocol.

Client RPCs are separate Get/Put/Delete/CAS methods. Followers return leader
hints; clients chase those hints and preserve mutation sequence numbers across
retries.

Generated protobuf code is committed, so building and testing do not require
`protoc`.

## 12. Known production gaps

- One static Raft group only: no sharding and no online membership changes.
- The production driver has a `Ready`-level fsync boundary but no deliberate
  leader-side proposal coalescing.
- No production snapshot compaction scheduler and no chunked snapshot
  streaming.
- No TLS, authentication, authorization, quotas, or admission control.
- No follower reads, multi-key transactions, secondary indexes, or watch
  API.
- One serialized apply/consensus loop per node; this is simple and
  deterministic but is also the throughput ceiling for a group.
- The consistency campaign is empirical testing under a defined fault model,
  not formal verification.
- Benchmark results are single-host localhost measurements and should not be
  generalized to a networked deployment.
