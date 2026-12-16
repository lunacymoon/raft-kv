# raft-kv design

## 1. Architecture

```mermaid
flowchart TB
    subgraph clients
        CLI["raftkv CLI"]
        LIB["client.Client<br/>(session id + seq, retries)"]
    end

    subgraph node["one raft-kv node"]
        HTTP["HTTP API<br/>server/http.py"]
        CORE["ServerCore (sans-I/O)<br/>kv/core.py"]
        KV["KVStateMachine<br/>+ session table<br/>kv/state_machine.py"]
        RAFT["RaftNode (pure)<br/>raft/node.py"]
        subgraph driver["driver: the only code that does I/O"]
            ASYNC["asyncio driver<br/>server/node_server.py"]
            SIM["simulated driver<br/>sim/simulator.py"]
        end
        WAL["FileStorage (WAL + snapshot, fsync)<br/>raft/storage.py"]
        MEM["MemoryStorage (synced / unsynced)<br/>raft/storage.py"]
        NET["TCP transport<br/>server/transport.py"]
        FNET["fake network<br/>drop/delay/dup/partition"]
    end

    CLI --> LIB --> HTTP --> CORE
    CORE -- "propose / read_index" --> RAFT
    RAFT -- "Ready: storage ops, messages,<br/>committed entries, read states" --> CORE
    CORE -- apply --> KV
    ASYNC --> WAL
    ASYNC --> NET
    SIM --> MEM
    SIM --> FNET
```

The design rule is that **every line of protocol logic is pure**.
`RaftNode` takes inputs (`tick()`, `step(msg)`, `propose(cmd)`,
`read_index(id)`, `compact(index, data)`) and accumulates outputs in a
`Ready` (`raft/messages.py`): storage operations, outgoing messages,
committed entries, a snapshot to restore, completed reads. It has no clock
(time is `tick()` calls), no sockets, no disk and no global randomness (an
injected `random.Random`). `ServerCore` does the same one layer up: it turns
client requests into proposals / ReadIndex calls and turns released `Ready`s
into client responses.

There are two drivers around the same core:

* `server/node_server.py`: asyncio, real TCP between peers, HTTP for clients,
  `FileStorage` with `fsync`, group commit on a worker thread.
* `sim/simulator.py`: a single-threaded discrete-event simulation with a
  virtual clock, a fake network and simulated disks.

Because the drivers are thin, what the simulator tests is the code that runs
in production. The only production code the simulator does not exercise is
the TCP transport, the HTTP parser and `FileStorage`. Those have their own
tests (`tests/test_server.py` runs three real servers over TCP with fsync,
kills the leader and restarts it from disk; `tests/test_storage_kv_checker.py`
covers torn WAL tails and crashes during snapshotting), plus the Docker chaos
test.

### The I/O contract ([INV-PERSIST-BEFORE-SEND])

> Nothing a step produced (message, applied entry, client reply) leaves the
> process before the storage operations of that step **and every earlier
> step** are durable.

That one rule covers "persist `currentTerm`/`votedFor` before answering a
vote", "persist entries before acknowledging them", and "a leader counts
itself in the commit quorum only for entries it has persisted". Both drivers
implement it with a FIFO pipeline: take every pending `Ready`, write their
ops, `fsync` once, then release all of them in order. While one `fsync`
runs, the event loop keeps stepping the core, so the next `fsync` covers
everything that arrived meanwhile: group commit. `--no-batch` turns this off
(one `fsync` per event, inline) for the benchmarks.

The leader counting itself before its own `fsync` completes is safe *because*
of the FIFO rule: a commit decided at step *k* is only acted upon (applied,
replied, or advertised to followers) after step *k*'s batch is synced, which
implies the leader's earlier appends are synced too. The simulator's
`no-fsync` variant breaks exactly this rule and is caught (§5).

## 2. Raft features

| Feature | Where | Notes |
|---|---|---|
| Leader election, randomized timeouts | `RaftNode.tick`, `_campaign`, `_become_candidate` | timeouts drawn from the injected RNG |
| Pre-vote (thesis §9.6) | `_campaign`, `_handle_request_vote` | a partitioned node cannot inflate terms |
| Check-quorum + leader stickiness (§4.2.3, §6.2) | `tick`, `_in_lease`, `step` | a leader without a quorum steps down; followers that recently heard a leader ignore RequestVote |
| Log replication with conflict hints | `_send_append`, `_handle_append`, `_handle_append_resp` | probe state (one in flight) / replicate state (optimistic pipelining), retransmit when a heartbeat interval passes without progress |
| Commit only current-term entries by counting | `_maybe_commit` | Figure 8; see `tests/test_figure8.py` |
| Persistence of term / vote / log, with fsync | `Ready.storage_ops` -> `FileStorage` | CRC-framed WAL, torn tails truncated on load |
| Snapshots, log compaction, InstallSnapshot | `compact`, `_handle_install_snapshot`, `FileStorage._rewrite` | snapshot carries the KV data **and** the session table **and** the voter set |
| Linearizable reads: ReadIndex | `read_index`, `_read_ack`, `take_ready` | §3 |
| Membership change, single-server (stretch goal, done) | `propose_config`, `_set_config`, `_recompute_config` | §4 |
| Exactly-once client semantics | `KVStateMachine.apply` | §3.2 |

Not implemented: leadership transfer, learners / non-voting catch-up before
a node joins, chunked or streamed InstallSnapshot (a snapshot is one
message), lease-based reads, and session expiry.

## 3. Client-visible semantics

### 3.1 Reads: ReadIndex, not leases

A GET goes to the leader, which:

1. waits until it has committed an entry from its **current term** (its
   no-op), otherwise its commit index may be behind the true one
   ([INV-READINDEX-CURRENT-TERM]);
2. records `read_index = commit_index`;
3. confirms it is still the leader by collecting heartbeat acknowledgements
   from a majority that were sent **after** the read was registered (each
   AppendEntries carries a `read_ctx` sequence number that followers echo);
4. answers once its state machine has applied `read_index`.

Reads registered within one step share one heartbeat round, so ReadIndex
costs one round-trip per batch of reads, not per read.

**Why not leader leases?** A lease read skips step 3 by assuming that no
other leader can be elected within an election timeout of the last quorum
contact. That holds only if clocks advance at roughly the same rate and the
process cannot be paused for longer than the lease, which is exactly what a
GC pause, a VM migration or `docker pause` violates. The simulator models
both (nodes tick at different rates, 8 to 12 ms per tick, and `freeze`
faults stop a node for up to 1.5 s while the world moves on). ReadIndex
needs no timing assumption for safety, and costs one extra round-trip of
latency, which on a LAN is the cheaper side of the trade.

The deliberately broken variants show the difference:

* `local-reads`: any node answers from local state. Caught in 20 / 20 seeds.
* `leader-local-reads`: a node that *believes* it is leader answers from
  local state with no quorum round. Caught in roughly 3% of default seeds:
  it needs a deposed leader that still gets client reads, which mostly
  happens after a freeze. On the real Docker cluster this variant is hidden
  almost perfectly by check-quorum (an isolated leader steps down within
  150-300 ms, before the majority's election can finish), so the chaos
  script disables check-quorum in its unsafe mode to make the bug
  observable; with it on, the window is a GC pause. That is a nice
  illustration of why check-quorum is not a substitute for ReadIndex: it
  narrows the window to "pauses", it does not close it.

### 3.2 Writes: exactly-once ([INV-EXACTLY-ONCE])

Each client is a session: a random id plus a sequence number incremented per
logical write. Retries (timeout, leader change, dropped connection) resend
the same `(cid, seq)`. The state machine keeps `cid -> (last seq, result)`;
a duplicate returns the stored result without executing, an older seq
returns `stale_request` (HTTP 409). The table is in the snapshot, so dedup
survives compaction, InstallSnapshot and restarts.

Without it (`no-dedup` variant), a CAS whose response was lost and then
retried executes twice: the retry finds its own write and reports
`swapped: false`. The checker catches this in 20 / 20 seeds.

A leader that loses leadership fails its pending writes with `retry` rather
than "failed": a write appended by the old leader may still commit under the
new one, and only the session table makes the retry safe.

Lesson from development (bug log #3): session ids must be unique forever. A
benchmark that derived ids from a fixed RNG seed reused old sessions and saw
every write rejected as stale.

## 4. Membership changes

Single-server changes (Raft thesis ch. 4): the new configuration takes
effect on each server as soon as the config entry is **appended** (not when
committed), quorums are computed over the current configuration, and:

* only one change may be uncommitted at a time;
* the leader must first commit an entry in its own term (Ongaro's 2015 fix
  for the single-server algorithm, otherwise two configurations can each
  elect a leader);
* a leader that removes itself keeps replicating until the change commits,
  does not count itself in that quorum, then steps down;
* truncating a config entry reverts to the previous configuration
  (`_recompute_config`);
* the voter set is part of every snapshot.

A joining node boots with an empty voter set and never campaigns until it
receives a configuration that includes it. The `membership` simulator
profile starts 3 of 5 nodes as voters and adds/removes a voter every
0.5-2.5 s while all other faults run (about 6 committed changes per seed).

Limitation: there is no learner phase, so adding an empty node to a busy
3-node cluster immediately raises the quorum to 3 of 4 while the new node
catches up.

## 5. Deterministic simulation

`python -m raftkv.sim --seed N` runs one world. A single seeded RNG drives the
network, the disks, the fault schedule and the clients; every node gets its
own derived RNG. Events are processed from a heap ordered by
`(virtual time, sequence number)`. There are no threads and no wall clock, so
a seed replays exactly; `tests/test_sim.py` asserts that, and runs are
identical across `PYTHONHASHSEED` values. A 20-second virtual run of 5 nodes
and 6 clients takes about 0.2 s of CPU.

**Faults** (`Simulator._fault`, every ~400 ms virtual by default):

* network: per-message drop (5%), duplicate (3%), delay 1-12 ms with a 2%
  tail of 50-400 ms (so reordering is constant); symmetric partitions,
  one-way links, isolating the leader;
* crash and restart, 50% of them as power loss (writes not yet fsynced are
  lost), 40% restarted within 1-30 ms ("bounce");
* freeze: a node (often the leader) stops processing for 0.1-1.5 s, then
  resumes with a backlog of client requests and stale beliefs;
* clock-rate skew: nodes tick every 8-12 ms;
* disk latency 1-4 ms per fsync, with group commit;
* membership changes (profile `membership`);
* a targeted fault: right after a node sends a vote, crash and restart it
  (probability 10%, 50% in `split-votes`). See bug-log entry 7: random crash
  timing almost never lands inside that window.

After `duration_ms`, faults stop, the network heals and every node restarts;
every client operation then has to finish within `drain_ms` (a liveness
check).

**Checks** (any failure prints `reproduce: python -m raftkv.sim --seed ...`):

| Property | Checked in |
|---|---|
| Election Safety: at most one leader per term | `Simulator.observe_ready` (on every election) |
| Leader Completeness: a leader elected with the highest term contains every entry any node has applied | `_check_leader_completeness` |
| State Machine Safety: no two nodes apply different entries at an index | `observe_applied` (every apply, every node) |
| Log Matching: if two logs agree at an index they agree on the whole prefix | `_check_log_matching` (every 2 s and at the end) |
| Committed entries are never truncated | assertion in `RaftNode._truncate` |
| Linearizability of the client history | `raftkv.check.linearizability` |
| Liveness after healing | `Simulator.run` |

**Profiles:** `default`, `calm`, `lossy`, `crashy` (twice the faults, every
crash a power loss), `three` (3 nodes), `membership`, `no-prevote`
(pre-vote and check-quorum off), `split-votes` (near-identical election
timeouts).

### Does the harness actually catch bugs?

A sweep with 0 failures only means something if broken code fails it. Each
row is a one-line switch in the code (`RaftConfig` / `CoreOptions`
`unsafe_*`), run with `--broken NAME`:

| Broken variant | What it breaks | Detection (failing seeds) | Caught by |
|---|---|---|---|
| `local-reads` | any node serves GET locally | 20 / 20 | linearizability |
| `no-dedup` | no session table | 20 / 20 | linearizability |
| `skip-log-check` | votes ignore the "log at least as up-to-date" rule | 39 / 50 | Leader Completeness |
| `no-fsync` | reply before fsync | 28 / 300 (`crashy`) | Leader Completeness / State Machine Safety |
| `forget-vote` | `votedFor` not persisted | 13 / 300 (`split-votes`) | Election Safety |
| `leader-local-reads` | leader serves GET without ReadIndex | 9 / 300 | linearizability |
| `commit-previous-term` | Figure 8 | 0 / 2000 with the current fault mix (1 / 1000 with an earlier one, `crashy`, `max_append=1`) | the scripted `tests/test_figure8.py` |

CI runs each of these with `--expect-failure`, so a refactor that blinds the
harness fails the build. The low rates are informative: they say which bugs a
random search reaches easily and which need either targeted faults (votes)
or a scripted schedule (Figure 8).

## 6. Linearizability checker

`raftkv/check/linearizability.py`, about 250 lines, no dependencies.

* **Model:** one register per key with `get`, `put`, `delete` (returns
  whether the key existed) and `cas(expected, new)` (returns whether it
  swapped).
* **Partitioning:** linearizability is compositional, so the history is
  split by key and each key is checked alone (as in Porcupine). This turns
  one exponential search into many small ones.
* **Search:** Wing & Gong's algorithm with Lowe's memoization: a DFS over a
  doubly linked list of call/return events, trying to linearize any call
  before the first pending return, with a cache of
  `(bitset of linearized ops, model state)` to prune revisits. Backtracks on
  hitting a return whose call is not yet linearized.
* **Unknown outcomes:** a write whose client gave up has return time
  `+inf` and an unknown result; it may take effect at any point after its
  call or never. Reads with unknown outcome are dropped.
* **Reporting:** on failure, the longest linearizable prefix found and the
  earliest-returning operations that could not be placed. In practice that is
  the stale read and the write it missed (example in the README).

Histories from the Docker cluster (about 30k-180k operations over 5 keys)
check in a few seconds to a minute and a half.

## 7. Storage format

`raft/storage.py`, `FileStorage`:

```
data/wal.log              [len u32][crc32 u32][json]...
data/snapshot-<idx>.json  {"index","term","voters","data":{kv, sessions}}
```

The first WAL record names the snapshot the log continues from. Records are
hard state `{"h":[term,vote]}`, appends `{"a":[entries]}` and truncations
`{"x":from}`. On load, the first record with a short body or bad CRC ends the
log and the file is truncated there (a torn write from a crash).

Taking a snapshot: write `snapshot-N.json.tmp`, fsync, rename; write a new
WAL (snapshot ref + hard state + retained entries) to `wal.log.tmp`, fsync,
rename over `wal.log`, fsync the directory; delete older snapshots. A crash
at any point leaves either the old pair or the new pair. The test
`test_file_storage_crash_during_snapshot_keeps_old_pair` covers this.

## 8. Trade-offs and limitations

* **Python.** The core is simple and inspectable, and the simulator runs
  thousands of seeds per minute, but one node saturates one core at a few
  thousand ops/s (see `benchmarks.md`). JSON encoding of every message and
  WAL record is a large part of that.
* **Snapshot = compaction point.** A node compacts its log exactly at the
  snapshot index, so a follower that is even slightly behind at that moment
  needs an InstallSnapshot instead of a few entries. etcd keeps a trailing
  window of entries after a snapshot; that would be the next improvement.
* **Whole-state snapshots** in one message and one JSON file: fine for
  megabytes, not for gigabytes.
* **Session table is never pruned.** Real systems expire sessions (with care:
  an expired session's retry must be rejected, not re-executed).
* **Reads go to the leader only.** Follower reads with ReadIndex forwarding
  would spread read load; not implemented.
* **No learners.** See §4.

## 9. Bugs found during development

The full log, with how each was found, is in [bug-log.md](bug-log.md).
In short:

| # | Found by | What |
|---|---|---|
| 1 | harness self-test | first sweeps were clean; confirmed the harness catches 3 of 4 broken variants |
| 2 | harness self-test | the Figure 8 bug was invisible to random testing; added a knob and a scripted test |
| 3 | benchmark on real cluster | client session ids reused across runs; stale requests reported as "retry" |
| 4 | code review under load | tick loop replayed missed ticks in a burst after a stall |
| 5 | integration test | a stopped server kept receiving Raft traffic (Python 3.12 `Server.close()`) |
| 6 | Docker chaos test | chaos script could not expose stale reads: client and peer traffic shared one network; pauses outlasted client timeouts; leftover keys from a previous run |
| 7 | harness self-test | `forget-vote` and `skip-log-check` undetected in 1,200 seeds; pre-vote masked one, the other needed a targeted fault |

No safety bug in the Raft core itself was found by the simulator after the
first version. The final sweep, with the fault mix described above, ran
16,000 seeds (8 profiles × 2,000, a quarter of them with one-entry appends
and a snapshot every 7 entries): 0 failures, 18.6 million client operations
checked, 322,000 crashes, 224,000 leader changes
([raw output](data/sim-sweep.txt)). Before that, 30,000 seeds with an
earlier, gentler fault mix (no bounce restarts or vote-time crashes) were
also clean. I take that as evidence about the harness's reach, not as proof of
correctness, which is why every detection rate above is published.
