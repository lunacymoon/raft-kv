# Benchmarks

All numbers below were measured on 2026-12-16 with `scripts/bench.sh` and
`scripts/failover.py`; raw results are in [`data/`](data/). Nothing here is
estimated or copied from elsewhere.

**Machine.** Apple M5 (10 cores), 16 GB RAM, macOS 27.2. The cluster runs
in Docker Desktop's Linux VM (10 vCPUs, 8 GB, kernel 7.0.14-linuxkit) with
each node's data on a Docker named volume. Nodes, network and load
generator all share the one machine, so these numbers measure the
implementation's CPU cost far more than any network. Expect the absolute
numbers to differ elsewhere; the *ratios* are the interesting part.

**Setup.** Each configuration starts from empty volumes. The load generator
(`raftkv.tools.bench`) runs in a container on the client network, 4
processes, closed loop: every client sends its next request as soon as the
previous one returns. 15 s measured after a 2 s warm-up. Values are 100
bytes over 1,000 keys. Writes are `PUT` with a session id + seq (the
exactly-once path); reads are linearizable `GET`s (ReadIndex). Defaults:
10 ms ticks, heartbeat 30 ms, election timeout 150-300 ms, pre-vote and
check-quorum on, snapshot every 10,000 entries.

## Headline

| | 3 nodes | 5 nodes |
|---|---:|---:|
| writes/s, 128 clients | 10,574 | 11,042 |
| write latency p50 / p99, 128 clients | 10.7 / 29.7 ms | 10.6 / 24.3 ms |
| write latency p50 / p99, 1 client | 1.16 / 3.16 ms | 1.43 / 6.30 ms |
| linearizable reads/s, 128 clients | 30,899 | 18,423 |
| leader failover, median (max) of 10 SIGKILLs | ≤ 301 (432) ms | ≤ 213 (260) ms |

![write throughput vs clients](img/throughput.svg)

## Writes, 3 vs 5 nodes (fsync on, group commit)

| clients | 3 nodes: ops/s | p50 | p99 | 5 nodes: ops/s | p50 | p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 776 | 1.16 ms | 3.16 ms | 562 | 1.43 ms | 6.30 ms |
| 4 | 1,056 | 3.58 ms | 7.94 ms | 719 | 5.00 ms | 14.25 ms |
| 16 | 2,508 | 5.89 ms | 13.96 ms | 2,311 | 6.44 ms | 14.72 ms |
| 64 | 7,854 | 7.34 ms | 19.56 ms | 7,385 | 7.83 ms | 17.34 ms |
| 128 | 10,574 | 10.70 ms | 29.73 ms | 11,042 | 10.62 ms | 24.26 ms |

Throughput scales with concurrency because group commit amortizes one fsync
and one replication round over everything that arrived meanwhile. 5 nodes
cost ~28-32% at 1-4 clients (the leader waits for the 3rd-fastest of 5
instead of the 2nd-fastest of 3) and nothing measurable at 128 clients,
where the leader's single Python core is the bottleneck either way. With
every node sharing one machine, the 5-node cluster also has less CPU per
node; on separate machines I would expect the gap at low concurrency to stay
and the high-concurrency numbers to rise for both.

## Reads (ReadIndex)

| | clients | ops/s | p50 | p99 |
|---|---:|---:|---:|---:|
| 3 nodes, GET | 16 | 14,519 | 1.04 ms | 2.26 ms |
| 3 nodes, GET | 128 | 30,899 | 3.87 ms | 6.52 ms |
| 3 nodes, 50/50 GET/PUT | 128 | 18,232 | 6.35 ms | 15.10 ms |
| 5 nodes, GET | 16 | 7,273 | 2.01 ms | 5.32 ms |
| 5 nodes, GET | 128 | 18,423 | 6.36 ms | 13.17 ms |
| 5 nodes, 50/50 GET/PUT | 128 | 13,868 | 8.39 ms | 22.32 ms |

Reads never touch the log or the disk, but each batch of reads costs one
heartbeat round to a majority, so they are ~3x cheaper than writes on 3
nodes. The 5-node cluster pays for two extra heartbeat fan-outs per batch on
a CPU-bound leader.

## What durability and group commit cost

![durability vs throughput](img/durability.svg)

3 nodes, `PUT`:

| configuration | clients | ops/s | p50 | p99 |
|---|---:|---:|---:|---:|
| fsync + group commit (default) | 1 | 776 | 1.16 ms | 3.16 ms |
| | 16 | 2,508 | 5.89 ms | 13.96 ms |
| | 128 | 10,574 | 10.70 ms | 29.73 ms |
| **no fsync** (`--no-fsync`, unsafe) | 1 | 1,733 | 0.55 ms | 0.98 ms |
| | 16 | 6,849 | 2.31 ms | 3.90 ms |
| | 128 | 18,352 | 6.48 ms | 12.78 ms |
| **fsync per event, no batching** (`--no-batch`) | 1 | 838 | 1.12 ms | 2.23 ms |
| | 16 | 1,340 | 12.05 ms | 20.67 ms |
| | 128 | 1,450 | 80.32 ms | 157.99 ms |

* **fsync costs 1.7-2.7x** in throughput here. Docker Desktop's VM disk
  syncs in ~1.3 ms (p50; p99 ~20 ms, measured separately in a container on
  the same VM), much faster than
  a cloud network disk; on slower disks the gap grows.
* **Group commit is a 7x win at 128 clients.** Without it every incoming
  message triggers its own fsync inline, the event loop stalls on the disk,
  and throughput flattens at ~1,400 writes/s whatever the load. With one
  client there is nothing to batch, so both modes are the same.
* The "no fsync" row is not a safe configuration: the simulator's
  `no-fsync` variant shows how acknowledged writes get lost after a power
  failure (see `design.md`, §5).

## Leader failover

`scripts/failover.py`, 10 rounds per cluster size: SIGKILL the leader's
container, poll every surviving node's `/status` until one reports itself
leader in a higher term, then issue a `PUT` to it. Restart the killed node
and let the cluster settle for 2 s between rounds.

| | new leader elected: median | min | max | first acknowledged write: median | max |
|---|---:|---:|---:|---:|---:|
| 3 nodes | 301 ms | 246 ms | 432 ms | 315 ms | 439 ms |
| 5 nodes | 213 ms | 171 ms | 260 ms | 217 ms | 264 ms |

These are **upper bounds**: they are measured from the moment `docker kill`
is *issued*, and on Docker Desktop that command itself takes 160-370 ms to
return. The process dies somewhere inside that window, and in most rounds
the new leader was already visible within a few ms of the command returning.
The floor is set by the configuration: a follower waits 150-300 ms of
silence (randomized) before a pre-vote round and a vote round, each one
round-trip. 5 nodes failed over faster here because with four survivors the
earliest of four randomized timeouts fires sooner than the earliest of two.

Client-side, `raftkv.client.Client` adds its own retry delay (exponential
backoff from 10 ms, capped at 200 ms) on top of these numbers.

## Reproduce

```bash
scripts/bench.sh                    # ~15 min: everything above
DUR=5 scripts/bench.sh              # quicker, noisier
python scripts/plot_bench.py        # regenerate the charts from docs/data/
```
