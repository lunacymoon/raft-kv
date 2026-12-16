# Development bug log

A running log, kept while building. Each entry says **who found it**
(simulator, checker, unit test, real cluster, code review) and how. Seeds are
reproducible with `python -m raftkv.sim --seed N ...` at the commit where the
entry was written; later fixes may change what a seed does.

---

### 1. First full simulator sweep: no safety violations (but see below)

The first version of the core passed 200 seeds × 7 profiles. A clean run
proves nothing about the harness, so before trusting it I enabled each
deliberately broken variant to confirm the harness catches it:

| variant | seeds failing (of 200, default profile) | caught by |
|---|---|---|
| `local-reads` (any node serves GET from local state) | 200 | linearizability checker |
| `no-dedup` (session table disabled) | 199 | linearizability checker (retried CAS applied twice) |
| `no-fsync` (reply before fsync, crash loses page cache) | 1 (50/1000 with `--profile crashy`) | Leader Completeness check |
| `commit-previous-term` (Raft Figure 8) | 0 | not caught: see entry 2 |

### 2. Figure 8 bug was invisible to random testing (harness gap)

`unsafe_commit_previous_term` lets a leader commit an entry from an earlier
term by counting replicas. With default settings 0 of 3000 seeds failed.
Reason: a new leader appends its no-op and ships it **in the same
AppendEntries batch** as the old-term entries, so followers acknowledge both
at once and the window in which only the old entry is replicated on a
majority almost never exists.

Fix (to the harness): made the batch size a simulator knob
(`--set max_append=1`). With `--profile crashy --set max_append=1` the
simulator catches it (seed 818 of 1000: *Leader Completeness: n4 (term 8)
has term 6 at committed index 106, expected 4*). Also added a scripted unit
test that replays the exact Figure 8 schedule against the pure core
(`tests/test_figure8.py`), because a 1-in-1000 detection rate is not a test.

### 3. Benchmark client reused session ids across runs (real cluster)

Found by: running `bench --mix mixed` after `bench --mix put` against the
same cluster. Every write timed out; reads worked.

Cause: the bench derived client ids from `random.Random(i)`, so the second
run reused the first run's session ids starting again at `seq=1`. The session
table correctly classified those as stale (`seq < last applied seq`), but the
HTTP layer mapped `stale_request` to 503 ("retry"), so the client retried the
same request until its 5 s deadline.

Fix: clients always generate a random session id; `stale_request` is now
HTTP 409 and the client raises instead of retrying. Lesson recorded in the
design doc: session ids must never be reused, which is why they are random
128-bit-ish ids and not hostnames/pids.

### 4. Tick loop replayed missed ticks in a burst (code review during load test)

While investigating leader churn under load I found that the asyncio tick
loop, after an event-loop stall, executed all missed ticks back to back. A
150 ms stall turns into 15 consecutive ticks that can expire an election
timer before the heartbeat that is already sitting in the socket buffer is
read. Fixed by skipping missed ticks (`node_server._tick_loop`). Not proven
to be the cause of the churn observed in that run (which I could not
reproduce afterwards), but clearly wrong.

### 5. Stopped node kept receiving Raft traffic (integration test)

Found by: `tests/test_server.py`, which kills the leader *in-process* and
later restarts it from its data directory. The restarted node stayed at
applied index 53 while the cluster was at 584.

Cause: on Python 3.12 `asyncio.Server.close()` stops accepting but leaves
already-accepted connections open. The stopped node's reader coroutines kept
running in the same event loop and fed messages to the dead `RaftNode`, so
the leader's sender never noticed a broken connection and never reconnected
to the restarted instance. (A real process kill closes the sockets, so the
Docker cluster would not have shown this; a graceful shutdown would.)

Fix: transport and HTTP server track accepted connections and close them on
stop.

### 6. The Docker chaos test could not see stale reads (harness gap, real cluster)

Found by: running `scripts/chaos.sh` with the deliberately broken
leader-local reads. Four runs in a row (28k-180k operations each) came back
"linearizable". Three separate problems, fixed one at a time:

1. Peers and clients shared one Docker network, so isolating a node cut off
   its clients too: a deposed leader never received a read to answer
   wrongly. Fix: two networks (`raft` for peers, `client` for clients); the
   chaos script partitions only `raft`.
2. With check-quorum on, an isolated leader steps down within 150-300 ms,
   before the majority can elect a successor, so the window for a stale
   read is essentially empty except after a process pause. Pauses longer
   than the client's attempt timeout produced no observable reads either,
   and reads queued *during* a pause were invoked before the new leader's
   writes, so returning the old value is legal. The unsafe chaos mode now
   also disables check-quorum (documented in the script and design doc),
   and isolation lasts 2-6 s.
3. My manual reproduction "caught" a violation that was not one: the cluster
   still held keys from the previous run, and the checker (correctly)
   rejected reads of values it never saw written. Fix: every workload run
   uses a fresh random key prefix.

After the fixes the unsafe run fails (`get(k2) => 'w9-...3721'` after a
newer write completed) and the correct build passes.

### 7. Two classic Raft bugs were invisible to the simulator (harness gap)

Added two more broken variants to measure the harness: `skip-log-check`
(grant votes without the "candidate's log is at least as up-to-date" rule)
and `forget-vote` (`votedFor` not persisted). Both survived 1,200 seeds.

* `skip-log-check`: pre-vote performs the same up-to-date check, so a stale
  candidate never got to the real vote: pre-vote masked the bug. When the
  bug is placed in the shared check (as it would be in real code) it is
  caught in 39 of 50 seeds by the Leader Completeness check.
* `forget-vote`: a double vote needs a crash *after* granting a vote and a
  second candidate asking *in the same term*: a window of a few
  milliseconds. Random crashes (restarted after 50-2000 ms) essentially never
  hit it. Added (a) "bounce" restarts within 1-30 ms, (b) a targeted fault
  that crashes a node right after it sends a vote (FoundationDB calls this
  "buggify"), and (c) a `split-votes` profile with nearly identical election
  timeouts. Now caught in 13 of 300 seeds: `Election Safety: n1 and n5 both
  leader in term 1`.

Also found while doing this: an assertion inside a node (a broken leader
computing `prev_term` for an index it does not have) crashed the whole
multi-process sweep instead of being reported as a failing seed. Any
exception inside the simulation is now a reported failure with its seed.
