# kvstore — a replicated, crash-safe key-value store in C++17

A key-value database built from scratch: an **LSM-tree storage engine**
(write-ahead log, skip-list memtable, SSTables with sparse indexes and bloom
filters, background compaction) replicated across a cluster with the **Raft
consensus algorithm** over a hand-written TCP RPC layer. No third-party
runtime dependencies: just the C++ standard library and POSIX.

```
            clients (text protocol over TCP)
                 │  PUT / GET / DEL / STATUS
                 ▼
 ┌──────────────── node 1 (leader) ────────────────┐      ┌── node 2 ──┐
 │  client server ─► Raft core ─► replicated log ──┼─────►│  Raft core │
 │                      │ committed entries        │ TCP  │  LSM engine│
 │                      ▼                          │      └────────────┘
 │  LSM engine:  WAL ─► memtable (skip list)       │      ┌── node 3 ──┐
 │                         │ flush                 ├─────►│  ...       │
 │                         ▼                       │      └────────────┘
 │       SSTables (sparse index + bloom) ◄─ compaction
 └─────────────────────────────────────────────────┘
```

## Results

Measured on an Apple M4 laptop (10 cores, local SSD); reproduce with the commands below.

| Benchmark | Result |
|---|---|
| Storage engine, 1M random writes (20 B keys, 100 B values) | **226,000 writes/s**, p99 8.1 µs |
| Storage engine, 1M random reads after compaction | **321,000 reads/s**, p99 4.4 µs |
| Storage engine, reads of missing keys (bloom filter short-circuit) | **3.2M reads/s**, p99 0.4 µs |
| Storage engine, fsync on every write | 30,000 writes/s, p99 57 µs |
| 3-node Raft cluster, 8 clients, fsync on, replicated writes | **9,200 writes/s**, p50 0.8 ms, p99 2.0 ms |

On macOS `fsync` does not force the drive's own cache (that needs
`F_FULLFSYNC`), so the fsync numbers are optimistic compared with Linux.

## Design

### Storage engine (`src/storage`)

| Component | What it does | Complexity |
|---|---|---|
| `SkipList` | Ordered memtable with probabilistic levels (p = 1/4), arena-allocated nodes | O(log n) insert / lookup |
| `LogWriter` / `readLog` | Append-only log; each record is `[crc32][len][payload]` | O(1) append |
| `SSTableBuilder` / `SSTable` | Immutable sorted file: data blocks of 16 entries, sparse index, bloom filter, footer with magic number | O(log b) index search + one block read |
| `BloomFilter` | 10 bits/key, double hashing (Kirsch–Mitzenmacher), ~1% false positives | O(k) |
| `MergingIterator` | K-way heap merge across memtable and tables; newest version wins | O(log k) per entry |
| `Engine` | Write path, read path, flush, manifest, background compaction | — |

**Write path:** append to the WAL → insert into the memtable → when the memtable
exceeds 4 MiB, write it as a new SSTable and start a fresh WAL.
**Read path:** memtable, then SSTables newest-first; bloom filters skip tables
that cannot contain the key, so a lookup for a missing key usually touches no disk.
**Compaction:** a background thread merges all tables into one when there are 4,
discarding overwritten values and tombstones. It merges without holding the
engine lock, so reads and writes continue meanwhile.

**Crash safety.** Every file becomes visible only through `write tmp → fsync →
rename → fsync dir`. A `MANIFEST` file is the single source of truth for which
tables are live, so a crash at any instant leaves either the old or the new
state. On startup the engine deletes half-written `.tmp` files and orphan tables
that never reached the manifest, and replays WAL records up to the first torn or
corrupt one (checksums catch both), truncating the bad tail before appending again.

### Raft (`src/raft`)

The consensus core is a **deterministic state machine with no I/O**: time enters
through `tick()`, messages through `step()`, and output leaves through
`takeOutbox()` and `takeCommitted()`. That is what makes it testable with a
simulated network (below). It implements:

- randomized election timeouts, `RequestVote` with the log up-to-date check (§5.4.1)
- log replication with the log-matching property and conflict truncation
- fast log backtracking: a rejection carries the first index of the conflicting term
- pipelined replication: `nextIndex` advances optimistically when entries are sent
- commit only by counting replicas of current-term entries (§5.4.2), with a no-op
  appended by every new leader
- durable `term`, `votedFor` and log (`FileStorage`) written before replying

### Server (`src/server`, `src/net`)

`kvnode` wires one Raft core, one LSM engine (the replicated state machine) and
two TCP listeners: length-prefixed binary frames between nodes and a line-based
text protocol for clients. Each peer has one sender thread with its own queue,
and messages to a dead peer are dropped because Raft retries them anyway.
**Every command, reads included, goes through the Raft log, so every answer is
linearizable**: a deposed leader can never serve a stale read. Followers answer
`REDIRECT host:port` with the leader's address.

## Testing

| Suite | What it proves |
|---|---|
| `skiplist_test`, `bloom_test` | Ordering vs `std::map` on 20k random ops; no false negatives; FPR < 2% |
| `wal_test` | Torn tail and flipped-byte corruption are detected; appends after recovery stay readable |
| `sstable_test` | Lookups across block boundaries; unsorted input rejected; corrupt footer detected; no file left by an unfinished build |
| `engine_test` | **Property test**: random puts/deletes vs a `std::map` model across 4 restarts with constant flushes and compactions; **process crash** via `fork` + `_exit`; orphan/temp files ignored; 4 concurrent readers + 1 writer |
| `raft_test` | Single leader per term; replication order; leader crash; **minority partition cannot commit and is overwritten after healing**; durable storage |
| `raft_test` chaos | **100 seeds** × 200 steps of 15% message loss, reordering, random partitions, crashes and restarts. Election safety and state-machine safety are checked on every message; no acknowledged write may be lost |
| `cluster_test.py` | 3 real `kvnode` processes: **SIGKILL the leader**, keep writing, restart it, let it catch up, kill another node, verify all acknowledged writes |
| `raft_test` hostile input | Forged AppendEntries (non-contiguous or duplicated indexes, absurd `leaderCommit`), terms near overflow, non-member and self-impersonating senders, acks for entries that never existed |
| `hostile_test.py` | Attacks a live cluster over TCP: forged frames, 20 MiB headers followed by silence, hundreds of idle connections. Every node must stay up and keep serving |

CI (GitHub Actions) runs everything in three builds: Release, **AddressSanitizer +
UndefinedBehaviorSanitizer**, and **ThreadSanitizer**.

Two bugs found by these tests during development:
- *Split votes forever.* Two nodes derived the same RNG seed (`seed ^ id`
  collided), so their "random" election timeouts were identical. Fixed by mixing
  the seed with a multiplicative hash.
- *Replication message storm.* Without pipelining, every acknowledgement made the
  leader resend all unacknowledged entries, so the number of messages grew with
  concurrency (450 writes/s with 4 clients). Advancing `nextIndex` optimistically
  and ignoring stale acks raised it to 6,000 writes/s.

## Build and run

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build --output-on-failure      # all tests, including the 3-process cluster

./build/kvbench --keys 1000000                  # storage engine benchmark
python3 tools/cluster_bench.py build/kvnode --clients 8   # replicated write benchmark
```

Start a local 3-node cluster:

```bash
CLUSTER=1=127.0.0.1:7001:8001,2=127.0.0.1:7002:8002,3=127.0.0.1:7003:8003
for i in 1 2 3; do ./build/kvnode --id $i --cluster $CLUSTER --data data/n$i & done
printf 'PUT city San Jose\nGET city\nSTATUS\n' | nc 127.0.0.1 8001
```

## Security

The cluster protocol has **no authentication or encryption**, like an etcd or
Redis deployment without TLS, so run it only on a trusted network. Within that
model, the code assumes any byte off the wire may be hostile:

- **Raft input validation in the core:** senders must be cluster members (and not
  the receiver itself), entries must be contiguous with sane terms, the commit
  index is clamped to the local log, acks cannot confirm entries the leader
  never had, and terms above 2^62 are rejected so `++term` can never wrap.
  A security review found that a single forged `AppendEntries` could crash a
  node; `hostile_test.py` reproduces it against the old code.
- **Bounded resources:** frames are capped at 20 MiB and buffered as bytes
  actually arrive; entry counts are bounded by the bytes present; idle
  connections time out (10 s for peers, 120 s for clients); connections are
  capped per port; the server backs off when it runs out of file descriptors;
  writes are refused (`ERR busy`) once 10,000 entries are waiting to commit.
- **Failure isolation:** an exception while serving one connection drops that
  connection, never the process.
- **Memory safety:** ASan, UBSan and TSan builds of the full suite in CI;
  `cppcheck` reports no findings.

Next step: mutual TLS between peers, or at least an HMAC handshake with a
shared cluster secret, so a host on the network cannot pose as a member.

## Limitations and next steps

- **No log compaction / snapshots.** The Raft log grows without bound and a
  restarted node rebuilds its state by replaying the whole log (safe because
  replaying a prefix of the log in order is deterministic). InstallSnapshot is the next step.
- **Static membership.** Joint consensus for adding and removing nodes is not implemented.
- **Reads go through the log.** That is simple and linearizable but costs a
  replication round trip; ReadIndex or leader leases would make reads cheaper.
- **Full compaction only.** Every compaction merges all tables. Leveled
  compaction would bound write amplification on large datasets.
