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
