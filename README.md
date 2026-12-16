# raft-kv

[![CI](https://github.com/lunacymoon/raft-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/lunacymoon/raft-kv/actions/workflows/ci.yml)

A replicated key-value store built on a from-scratch implementation of Raft
in Python 3.12 (asyncio, no Raft library, no runtime dependencies). The
point of this project is not the store itself but the evidence that it is
correct: a deterministic fault-injecting simulator, a linearizability checker
I wrote for it, and deliberately broken variants that show the harness
catches the bugs it claims to catch.

## What is verified, and how

| Claim | Evidence | Run it |
|---|---|---|
| Raft safety: Election Safety, Log Matching, Leader Completeness, State Machine Safety, committed entries never truncated | Checked continuously inside the deterministic simulator under message drop / duplication / delay / reordering, partitions, one-way links, crashes with and without losing unsynced writes, process freezes, clock-rate skew and membership changes. **final sweep: 16,000 seeds across 8 fault profiles, 18.6 M client operations, 322 k crashes, 0 failures** ([raw](docs/data/sim-sweep.txt)) ([design.md §5](docs/design.md#5-deterministic-simulation)) | `python -m raftkv.sim --seeds 0:300 --profile crashy` |
| The KV service is linearizable (get / put / delete / CAS, exactly-once retries) | Every simulator run records the client history and checks it with [my own checker](src/raftkv/check/linearizability.py) (Wing & Gong search with memoization, partitioned by key like Porcupine) | same |
| ...also on a real cluster | `scripts/chaos.sh` kills (`SIGKILL`), isolates and freezes nodes of a 5-node Docker cluster for 2 minutes while 10 clients run; 180,810 operations, 0 unknown, linearizable | `scripts/chaos.sh 120` |
| The harness would notice if it were wrong | 7 one-line "broken" switches (local reads, no dedup, no fsync, forgotten votes, ...). Each one fails the simulator, and CI asserts that it still does. The same chaos script with leader-local reads turned on fails the checker. | `python -m raftkv.sim --seeds 0:20 --broken local-reads` |
| Raft's Figure 8 (committing an entry from a previous term) | Random search does not reach it, so a scripted test replays the exact schedule from the paper: the safe rule passes and the broken rule loses a committed entry | `pytest tests/test_figure8.py` |
| Durability | fsync before any message or reply that depends on the write; CRC-framed WAL with torn-tail recovery; crash-atomic snapshot+WAL rewrite (tested) | `pytest tests/test_storage_kv_checker.py` |

A sweep prints, for every failing seed, a one-line command that replays it
exactly (`FAIL seed=3: ...` / `reproduce: python -m raftkv.sim --seed 3 --profile default --broken local-reads`).
Replaying one seed shows the checker's explanation:

```console
$ python -m raftkv.sim --seed 3 --broken local-reads
seed=3 FAIL ops=1230/1230 unknown=0 leaders=14 max_term=17 crashes=18 partitions=13 ...
NOT LINEARIZABLE (3 key(s))
key 'k0': 399 ops; longest linearizable prefix:
   ok   [3, 4] c3: get(k0) => None
   ...
   ok   [30, 31] c5: put(k0, c5.3) => True
   ok   [32, 33] c5: put(k0, c5.4) => True
  ...then none of these could be linearized (earliest return first):
   ??   [34, 35] c5: get(k0) => 'c5.3'          <- c5 reads its own overwritten value
   ...
```

How often each broken variant gets caught, and why some are rare, is in
[design.md](docs/design.md#does-the-harness-actually-catch-bugs). The bugs
that the harness, the benchmarks and the chaos test did find while I built
this are logged in [docs/bug-log.md](docs/bug-log.md).

## Headline numbers

Measured on one Apple M5 laptop, with all nodes in Docker Desktop. Method
and full tables: [docs/benchmarks.md](docs/benchmarks.md).

| | 3 nodes | 5 nodes |
|---|---:|---:|
| durable writes/s (fsync, 128 clients) | 10,574 | 11,042 |
| write latency p50 / p99, 1 client | 1.16 / 3.16 ms | 1.43 / 6.30 ms |
| linearizable reads/s (128 clients) | 30,899 | 18,423 |
| leader killed, median time until a new leader (upper bound) | 301 ms | 213 ms |

Group commit is worth 7x at 128 clients. Turning fsync off (unsafe) is worth
1.7-2.7x.

## Quick start

Needs Docker. Host ports 9101-9105 must be free.

```bash
docker compose up -d --build
```

```bash
docker compose run --rm tools raftkv put greeting hello
```

```bash
docker compose run --rm tools raftkv get greeting
```

```bash
docker compose run --rm tools raftkv status
```

Or use plain HTTP against any node (followers answer `421` with the leader's id):

```bash
curl -s localhost:9101/status
```

```bash
curl -s -X PUT localhost:9101/kv/greeting -d '{"value": "hello"}'
```

Run the simulator and tests locally (Python 3.12+):

```bash
pip install -e '.[dev]' && pytest && python -m raftkv.sim --seeds 0:100 --jobs 8
```

## What's inside

```
src/raftkv/
  raft/      node.py       pure Raft state machine: no I/O, no clock, no asyncio
             storage.py    WAL + snapshots (file) and an in-memory disk that can lose unsynced writes
             messages.py, codec.py
  kv/        state machine (get/put/delete/cas + session table), request tracking
  server/    asyncio driver: TCP transport between peers, HTTP API, group-commit I/O loop
  client/    async client with retries and exactly-once request ids, `raftkv` CLI
  sim/       deterministic simulator: virtual clock, fake network and disks, fault schedule
  check/     linearizability checker
  tools/     workload generator (chaos test) and load generator (benchmarks)
scripts/     chaos.sh, bench.sh, failover.py, plot_bench.py
```

Raft features: randomized election timeouts, pre-vote, check-quorum with
leader stickiness, pipelined replication with fast conflict backtracking,
commit of current-term entries only, snapshots with InstallSnapshot and log
compaction, **ReadIndex** linearizable reads (chosen over leases, which need
bounded clock drift, a fault the simulator injects; reasoning in
[design.md §3](docs/design.md)), and single-server membership changes.

The core is a pure, sans-I/O state machine. The node returns a `Ready` batch
of storage writes, messages and committed entries, and the driver must make
the writes durable before sending the messages. That one contract is why
the same code runs unchanged in the simulator and in the server. The
architecture diagram, invariants (with the code that enforces each one) and
trade-offs are in [docs/design.md](docs/design.md).

## Not done

* No leadership transfer, no learner (non-voting catch-up) phase for new
  members, so adding an empty node raises the quorum immediately.
* Snapshots are sent whole in one message (no chunking), and the log is
  compacted exactly at the snapshot index (no trailing window), so a slightly
  lagging follower may need a full snapshot.
* Reads are served by the leader only (no follower reads, no lease reads).
* Client sessions are never expired.
* The benchmarks run on one machine, so they measure CPU cost more than
  network cost.

## License

[MIT](LICENSE)
