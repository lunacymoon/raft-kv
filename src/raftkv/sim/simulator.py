"""Deterministic simulation of a raft-kv cluster.

One seed fully determines a run: a single ``random.Random`` drives the
network, the fault schedule, the disks and the clients; every node gets its
own RNG derived from the seed. Time is virtual (integer milliseconds); events
live in a heap ordered by (time, sequence number). No threads, no sockets,
no wall clock -> the same seed replays bit-for-bit.

What the simulated world can do to the cluster:

* network: drop, delay (incl. long tails), duplicate and reorder messages;
  symmetric and one-way partitions; isolate the leader
* nodes: crash and restart, either keeping or losing writes that were
  written but not yet fsynced; freeze (a "GC pause") so a deposed leader
  keeps serving after the world moved on; tick at different rates
* disks: per-node latency, group commit (fsync batching)
* membership: add / remove voters while all of the above happens

What is checked:

* Election Safety, State Machine Safety, Log Matching and Leader
  Completeness, continuously (``_check_*``)
* linearizability of the recorded client history (``raftkv.check``)
* liveness: once faults stop, every client operation must complete
"""

from __future__ import annotations

import heapq
import itertools
import json
import random
import traceback
from dataclasses import dataclass, field, replace
from typing import Any

from ..check import linearizability as lin
from ..kv.core import CoreOptions, ServerCore
from ..raft import codec
from ..raft.messages import Entry, Message, Ready, RequestVoteResp
from ..raft.node import RaftConfig, RaftNode, Role
from ..raft.storage import MemoryStorage

TICK_MS = 10


@dataclass(frozen=True)
class SimConfig:
    nodes: int = 5
    clients: int = 6
    keys: int = 3
    duration_ms: int = 20_000  # faults + workload
    drain_ms: int = 15_000  # faults healed, clients finish
    # network
    drop: float = 0.05
    duplicate: float = 0.03
    delay_min: int = 1
    delay_max: int = 12
    long_delay: float = 0.02  # probability of a 50..400ms delay
    # faults: mean ms between fault events (0 = none)
    fault_every: int = 400
    lose_unsynced: float = 0.5  # fraction of crashes that are power losses
    crash_after_vote: float = 0.1  # targeted fault, see SimNode._release
    election_spread: int = 15  # ticks of randomization; small -> split votes
    # disks
    disk_min: int = 1
    disk_max: int = 4
    # raft / server
    pre_vote: bool = True
    check_quorum: bool = True
    snapshot_every: int = 40
    max_append: int = 16
    membership: bool = False
    codec_roundtrip: bool = True  # JSON-encode every message on the wire
    # deliberately broken variants
    unsafe_local_reads: bool = False
    unsafe_leader_local_reads: bool = False
    unsafe_no_dedup: bool = False
    unsafe_no_fsync: bool = False
    unsafe_commit_previous_term: bool = False
    unsafe_skip_log_check: bool = False
    unsafe_forget_vote: bool = False
    # client behaviour
    client_timeout_ms: int = 300
    give_up_ms: int = 3_000

    def describe(self) -> str:
        default = SimConfig()
        diffs = [
            f"{k}={getattr(self, k)}"
            for k in self.__dataclass_fields__
            if getattr(self, k) != getattr(default, k)
        ]
        return ", ".join(diffs) or "defaults"


PROFILES: dict[str, SimConfig] = {
    "default": SimConfig(),
    "calm": SimConfig(drop=0.0, duplicate=0.0, long_delay=0.0, fault_every=0),
    "lossy": SimConfig(drop=0.2, duplicate=0.1, long_delay=0.05),
    "crashy": SimConfig(fault_every=200, lose_unsynced=1.0),
    "three": SimConfig(nodes=3, clients=4),
    "membership": SimConfig(membership=True, nodes=5),
    "no-prevote": SimConfig(pre_vote=False, check_quorum=False),
    # near-identical election timeouts: constant split votes and term churn
    "split-votes": SimConfig(election_spread=2, fault_every=250, crash_after_vote=0.5),
}

BROKEN: dict[str, dict[str, Any]] = {
    "local-reads": {"unsafe_local_reads": True},
    "leader-local-reads": {"unsafe_leader_local_reads": True},
    "no-dedup": {"unsafe_no_dedup": True},
    "no-fsync": {"unsafe_no_fsync": True},
    "commit-previous-term": {"unsafe_commit_previous_term": True},
    "skip-log-check": {"unsafe_skip_log_check": True},
    "forget-vote": {"unsafe_forget_vote": True},
}


class InvariantViolation(AssertionError):
    pass


# ------------------------------------------------------------------- nodes


class SimNode:
    def __init__(self, sim: Simulator, nid: int, initial_voters: tuple[int, ...]) -> None:
        self.sim = sim
        self.id = nid
        self.storage = MemoryStorage(initial_voters)
        self.alive = False
        self.epoch = 0
        self.frozen_until = 0
        self.tick_ms = TICK_MS
        self.disk_queue: list[Ready] = []
        self.disk_batch: list[Ready] | None = None
        self.raft: RaftNode
        self.core: ServerCore

    def start(self) -> None:
        sim = self.sim
        cfg = sim.cfg
        state = self.storage.load()
        rcfg = RaftConfig(
            pre_vote=cfg.pre_vote,
            check_quorum=cfg.check_quorum,
            unsafe_commit_previous_term=cfg.unsafe_commit_previous_term,
            unsafe_skip_log_check=cfg.unsafe_skip_log_check,
            unsafe_forget_vote=cfg.unsafe_forget_vote,
            max_entries_per_append=cfg.max_append,
            election_timeout_max=15 + max(1, cfg.election_spread),
        )
        self.epoch += 1
        rng = random.Random(sim.seed * 7919 + self.id * 104729 + self.epoch)
        self.raft = RaftNode(self.id, rcfg, rng, state)
        opts = CoreOptions(
            snapshot_every=cfg.snapshot_every,
            unsafe_local_reads=cfg.unsafe_local_reads,
            unsafe_no_dedup=cfg.unsafe_no_dedup,
            unsafe_leader_local_reads=cfg.unsafe_leader_local_reads,
        )
        self.core = ServerCore(self.raft, opts, state.snapshot.data)
        self.alive = True
        self.disk_queue = []
        self.disk_batch = None
        sim.trace(
            f"n{self.id} start term={state.term} snap={state.snapshot.index} "
            f"log={len(state.entries)}"
        )
        sim.schedule(self.sim.rng.randint(0, self.tick_ms), ("tick", self.id, self.epoch))

    def crash(self, lose_unsynced: bool) -> None:
        self.alive = False
        self.storage.crash(lose_unsynced)
        self.disk_queue = []
        self.disk_batch = None
        self.sim.trace(f"n{self.id} CRASH lose_unsynced={lose_unsynced}")

    # -- the driver loop (same contract as the asyncio server) ---------------
    def pump(self) -> None:
        for tok, resp in self.core.take_immediate():
            self.sim.reply(self.id, tok, resp)
        while self.raft.has_ready():
            ready = self.raft.take_ready()
            self.sim.observe_ready(self, ready)
            if self.sim.cfg.unsafe_no_fsync:
                # BROKEN: release before durable; fsync "eventually".
                self.storage.write(ready.storage_ops)
                self._release(ready)
                if not self.sim.lazy_sync_scheduled.get(self.id):
                    self.sim.lazy_sync_scheduled[self.id] = True
                    self.sim.schedule(50, ("lazysync", self.id, self.epoch))
                continue
            self.disk_queue.append(ready)
        if self.disk_batch is None and self.disk_queue:
            self._start_disk()

    def _start_disk(self) -> None:
        batch, self.disk_queue = self.disk_queue, []
        for r in batch:
            self.storage.write(r.storage_ops)
        self.disk_batch = batch
        has_io = any(r.storage_ops for r in batch)
        lat = self.sim.rng.randint(self.sim.cfg.disk_min, self.sim.cfg.disk_max) if has_io else 0
        self.sim.schedule(lat, ("disk", self.id, self.epoch))

    def disk_done(self) -> None:
        self.storage.sync()
        batch, self.disk_batch = self.disk_batch, None
        assert batch is not None
        for r in batch:
            self._release(r)
        self.pump()

    def _release(self, ready: Ready) -> None:
        voted = False
        for m in ready.messages:
            self.sim.net_send(m)
            if isinstance(m, RequestVoteResp) and m.granted and not m.pre_vote:
                voted = True
        if voted and not self.sim.healing and self.sim.rng.random() < self.sim.cfg.crash_after_vote:
            # "buggify": crash right after a vote went out, restart at once.
            # Real crashes can land anywhere; this one lands where a forgotten
            # vote would let a node vote twice in the same term.
            self.sim.schedule(0, ("bounce", self.id))
        for tok, resp in self.core.release(ready):
            self.sim.reply(self.id, tok, resp)
        if self.core.applied_entries:
            self.sim.observe_applied(self, self.core.applied_entries)
            self.core.applied_entries = []


# ----------------------------------------------------------------- clients


@dataclass
class SimClient:
    cid: str
    seq: int = 0
    opnum: int = 0
    op: lin.Op | None = None
    req: dict[str, Any] = field(default_factory=dict)
    target: int = 1
    started: int = 0
    attempts: int = 0
    stopped: bool = False
    last_seen: dict[str, str | None] = field(default_factory=dict)


# --------------------------------------------------------------- simulator


@dataclass
class SimResult:
    seed: int
    config: SimConfig
    ok: bool
    error: str | None
    history: list[lin.Op]
    stats: dict[str, Any]

    def summary(self) -> str:
        s = self.stats
        status = "ok" if self.ok else "FAIL"
        return (
            f"seed={self.seed} {status} ops={s.get('ops_ok', 0)}/{s.get('ops_total', 0)} "
            f"unknown={s.get('ops_unknown', 0)} leaders={s.get('leader_changes', 0)} "
            f"max_term={s.get('max_term', 0)} crashes={s.get('crashes', 0)} "
            f"partitions={s.get('partitions', 0)} snapshots_installed={s.get('snap_installs', 0)} "
            f"config_changes={s.get('config_changes', 0)} msgs={s.get('messages', 0)}"
        )


class Simulator:
    def __init__(self, seed: int, cfg: SimConfig, trace: bool = False) -> None:
        self.seed = seed
        self.cfg = cfg
        self.rng = random.Random(seed)
        self.now = 0
        self._seq = itertools.count()
        self._events: list[tuple[int, int, tuple[Any, ...]]] = []
        self.tracing = trace
        self.trace_log: list[str] = []
        self.lazy_sync_scheduled: dict[int, bool] = {}

        ids = list(range(1, cfg.nodes + 1))
        initial = tuple(ids if not cfg.membership else ids[:3])
        self.nodes: dict[int, SimNode] = {}
        for i in ids:
            # Non-initial members boot with an empty voter set: they never
            # campaign until a committed config change adds them.
            self.nodes[i] = SimNode(self, i, initial if i in initial else ())
            self.nodes[i].tick_ms = self.rng.randint(8, 12)  # clock rate skew

        self.blocked: set[tuple[int, int]] = set()
        self.clients = [SimClient(f"c{i}") for i in range(cfg.clients)]
        self.history: list[lin.Op] = []
        self.order = 0  # strictly increasing "real time" for the history
        self.healing = False

        # global observations for invariant checks
        self.leaders: dict[int, int] = {}
        self.applied: dict[int, tuple[int, str]] = {}
        self.max_applied = 0
        self.stats: dict[str, Any] = {
            "crashes": 0,
            "partitions": 0,
            "leader_changes": 0,
            "snap_installs": 0,
            "config_changes": 0,
            "messages": 0,
        }
        self.admin_pending = False

    # -- infrastructure -------------------------------------------------------
    def trace(self, s: str) -> None:
        if self.tracing:
            self.trace_log.append(f"{self.now:>7} {s}")

    def schedule(self, delay: int, ev: tuple[Any, ...]) -> None:
        heapq.heappush(self._events, (self.now + delay, next(self._seq), ev))

    def tick_order(self) -> float:
        self.order += 1
        return float(self.order)

    # -- network --------------------------------------------------------------
    def net_send(self, m: Message) -> None:
        self.stats["messages"] += 1
        if (m.src, m.dst) in self.blocked:
            return
        if self.rng.random() < self.cfg.drop:
            return
        copies = 2 if self.rng.random() < self.cfg.duplicate else 1
        if self.cfg.codec_roundtrip:
            wire = json.dumps(codec.encode(m))
            payload: Any = ("raw", wire)
        else:
            payload = ("obj", m)
        for _ in range(copies):
            self.schedule(self._delay(), ("deliver", m.dst, payload))

    def _delay(self) -> int:
        if self.rng.random() < self.cfg.long_delay:
            return self.rng.randint(50, 400)
        return self.rng.randint(self.cfg.delay_min, self.cfg.delay_max)

    def reply(self, nid: int, token: Any, resp: dict[str, Any]) -> None:
        cid, opnum = token
        if self.rng.random() < self.cfg.drop / 2:
            return
        self.schedule(self._delay(), ("cresp", cid, opnum, nid, resp))

    # -- observations / invariants ---------------------------------------------
    def observe_ready(self, n: SimNode, ready: Ready) -> None:
        r = n.raft
        if ready.became_leader:
            self.stats["leader_changes"] += 1
            self.trace(f"n{n.id} LEADER term={r.term} last={r.last_index}")
            prev = self.leaders.get(r.term)
            if prev is not None and prev != n.id:
                raise InvariantViolation(
                    f"Election Safety: n{prev} and n{n.id} both leader in term {r.term}"
                )
            self.leaders[r.term] = n.id
            self._check_leader_completeness(n)
        if ready.restore is not None:
            self.stats["snap_installs"] += 1
            self.trace(f"n{n.id} install snapshot @{ready.restore.index}")

    def _check_leader_completeness(self, n: SimNode) -> None:
        r = n.raft
        max_term = max(x.raft.term for x in self.nodes.values())
        if r.term < max_term:
            return  # a stale election; it cannot commit anything
        if r.last_index < self.max_applied:
            raise InvariantViolation(
                f"Leader Completeness: n{n.id} leader of term {r.term} has last index "
                f"{r.last_index} < committed {self.max_applied}"
            )
        for idx in range(r.snap.index + 1, self.max_applied + 1):
            term = self.applied[idx][0]
            if r.term_at(idx) != term:
                raise InvariantViolation(
                    f"Leader Completeness: n{n.id} (term {r.term}) has term "
                    f"{r.term_at(idx)} at committed index {idx}, expected {term}"
                )

    def observe_applied(self, n: SimNode, entries: list[Entry]) -> None:
        for e in entries:
            fp = json.dumps([e.kind.value, e.data], sort_keys=True, default=list)
            seen = self.applied.get(e.index)
            if seen is None:
                self.applied[e.index] = (e.term, fp)
                if e.index > self.max_applied:
                    self.max_applied = e.index
                if e.kind.value == "config":
                    self.stats["config_changes"] += 1
                    self.trace(f"config committed @{e.index}: {e.data}")
            elif seen != (e.term, fp):
                raise InvariantViolation(
                    f"State Machine Safety: n{n.id} applied {(e.term, fp)} at index "
                    f"{e.index}, another node applied {seen}"
                )

    def _check_log_matching(self) -> None:
        alive = [n for n in self.nodes.values() if n.alive]
        for i, a in enumerate(alive):
            for b in alive[i + 1 :]:
                ra, rb = a.raft, b.raft
                lo = max(ra.snap.index, rb.snap.index) + 1
                hi = min(ra.last_index, rb.last_index)
                # find highest common index with equal terms, then require the
                # whole common prefix to be identical
                top = 0
                for idx in range(hi, lo - 1, -1):
                    if ra.term_at(idx) == rb.term_at(idx):
                        top = idx
                        break
                for idx in range(lo, top + 1):
                    ea, eb = ra.entry_at(idx), rb.entry_at(idx)
                    if (ea.term, ea.kind, ea.data) != (eb.term, eb.kind, eb.data):
                        raise InvariantViolation(
                            f"Log Matching: n{a.id}/n{b.id} agree at index {top} but "
                            f"differ at {idx}: {ea} vs {eb}"
                        )

    # -- faults -----------------------------------------------------------------
    def _fault(self) -> None:
        if self.healing:
            return
        ids = sorted(self.nodes)
        alive = [i for i in ids if self.nodes[i].alive]
        down = [i for i in ids if not self.nodes[i].alive]
        leader = next((i for i in alive if self.nodes[i].raft.role is Role.LEADER), None)
        choice = self.rng.random()
        max_down = (len(ids) - 1) // 2
        if choice < 0.25:
            # crash someone (prefer the leader half the time)
            if len(down) < max_down + 1:
                victim = leader if leader and self.rng.random() < 0.5 else self.rng.choice(alive)
                lose = self.rng.random() < self.cfg.lose_unsynced
                self.nodes[victim].crash(lose)
                self.stats["crashes"] += 1
                # 40%: a supervisor restarts the process almost immediately
                # ("bounce"): exercises crashes in the middle of an election.
                bounce = self.rng.random() < 0.4
                delay = self.rng.randint(1, 30) if bounce else self.rng.randint(50, 2000)
                self.schedule(delay, ("restart", victim))
        elif choice < 0.45:
            self._partition_random(ids)
        elif choice < 0.55 and leader is not None:
            # isolate the leader from everyone (clients can still reach it)
            self.blocked = {(leader, j) for j in ids if j != leader} | {
                (j, leader) for j in ids if j != leader
            }
            self.stats["partitions"] += 1
            self.trace(f"isolate leader n{leader}")
        elif choice < 0.62:
            a, b = self.rng.sample(ids, 2)
            self.blocked.add((a, b))
            self.trace(f"one-way block n{a}->n{b}")
        elif choice < 0.72 and alive:
            # GC pause: freeze a node (often the leader) for a while
            victim = leader if leader and self.rng.random() < 0.6 else self.rng.choice(alive)
            self.nodes[victim].frozen_until = self.now + self.rng.randint(100, 1500)
            self.trace(f"freeze n{victim} until {self.nodes[victim].frozen_until}")
        else:
            if self.blocked:
                self.trace("heal network")
            self.blocked = set()

    def _partition_random(self, ids: list[int]) -> None:
        shuffled = ids[:]
        self.rng.shuffle(shuffled)
        cut = self.rng.randint(1, len(ids) - 1)
        left, right = set(shuffled[:cut]), set(shuffled[cut:])
        self.blocked = {(a, b) for a in left for b in right} | {(b, a) for a in left for b in right}
        self.stats["partitions"] += 1
        self.trace(f"partition {sorted(left)} | {sorted(right)}")

    def _admin(self) -> None:
        """Membership changes: add or remove one voter via a client request."""
        if self.healing:
            return
        leader = next(
            (n for n in self.nodes.values() if n.alive and n.raft.role is Role.LEADER), None
        )
        if leader is not None and not self.admin_pending:
            voters = set(leader.raft.voters)
            others = [i for i in sorted(self.nodes) if i not in voters]
            if len(voters) <= 3 or (others and self.rng.random() < 0.5):
                if others:
                    voters.add(self.rng.choice(others))
            else:
                voters.discard(self.rng.choice(sorted(voters)))
            req = {"op": "config", "voters": sorted(voters)}
            self.trace(f"admin -> n{leader.id}: {req}")
            self.admin_pending = True
            self.schedule(self._delay(), ("creq", leader.id, ("admin", 0), req))
            self.schedule(2000, ("admin_reset",))
        self.schedule(self.rng.randint(500, 2500), ("admin",))

    # -- clients -------------------------------------------------------------------
    def _client_next(self, c: SimClient) -> None:
        if self.now >= self.cfg.duration_ms or c.stopped:
            c.stopped = True
            c.op = None
            return
        rng = self.rng
        key = f"k{rng.randrange(self.cfg.keys)}"
        c.opnum += 1
        r = rng.random()
        if r < 0.4:
            op = lin.Op(c.cid, "get", key)
            req: dict[str, Any] = {"op": "get", "k": key}
        else:
            c.seq += 1
            val = f"{c.cid}.{c.seq}"
            base = {"cid": c.cid, "seq": c.seq, "k": key}
            if r < 0.7:
                op = lin.Op(c.cid, "put", key, value=val)
                req = {"op": "put", "v": val, **base}
            elif r < 0.9:
                exp = c.last_seen.get(key)
                if rng.random() < 0.2:
                    exp = None
                op = lin.Op(c.cid, "cas", key, value=val, expected=exp)
                req = {"op": "cas", "exp": exp, "v": val, **base}
            else:
                op = lin.Op(c.cid, "delete", key)
                req = {"op": "delete", **base}
        op.call = self.tick_order()
        c.op, c.req, c.started, c.attempts = op, req, self.now, 0
        if self.cfg.unsafe_local_reads and op.kind == "get":
            c.target = rng.choice(sorted(self.nodes))
        self._client_send(c)

    def _client_send(self, c: SimClient) -> None:
        c.attempts += 1
        self.schedule(self._delay(), ("creq", c.target, (c.cid, c.opnum), dict(c.req)))
        self.schedule(self.cfg.client_timeout_ms, ("ctimeout", c.cid, c.opnum, c.attempts))

    def _client_resp(self, c: SimClient, opnum: int, frm: int, resp: dict[str, Any]) -> None:
        if c.op is None or opnum != c.opnum:
            return  # late/duplicate response for an earlier op
        op = c.op
        err = resp.get("error")
        if err == "not_leader":
            hint = resp.get("leader")
            c.target = hint if hint in self.nodes else self.rng.choice(sorted(self.nodes))
            self.schedule(self.rng.randint(2, 20), ("cretry", c.cid, c.opnum, c.attempts))
            return
        if err is not None:
            if err == "stale_request":
                raise InvariantViolation(f"client {c.cid} got stale_request for its current op")
            self.schedule(self.rng.randint(2, 20), ("cretry", c.cid, c.opnum, c.attempts))
            return
        op.ret = self.tick_order()
        if op.kind == "get":
            op.output = resp["value"]
            c.last_seen[op.key] = resp["value"]
        elif op.kind == "put":
            op.output = True
        elif op.kind == "delete":
            op.output = resp["existed"]
        else:
            op.output = resp["swapped"]
            if not resp["swapped"]:
                c.last_seen[op.key] = resp.get("cur")
        self.history.append(op)
        c.op = None
        self.schedule(self.rng.randint(0, 20), ("cnext", c.cid))

    def _client_timeout(self, c: SimClient, opnum: int, attempt: int) -> None:
        if c.op is None or opnum != c.opnum or attempt != c.attempts:
            return
        if self.now - c.started > self.cfg.give_up_ms and not self.healing:
            # give up: the op's fate is unknown (it may still take effect)
            self.history.append(c.op)
            c.op = None
            self.schedule(0, ("cnext", c.cid))
            return
        c.target = self.rng.choice(sorted(self.nodes))
        self._client_send(c)

    # -- main loop ------------------------------------------------------------------
    def run(self) -> SimResult:
        cfg = self.cfg
        error: str | None = None
        for n in self.nodes.values():
            n.start()
        for c in self.clients:
            self.schedule(self.rng.randint(0, 50), ("cnext", c.cid))
        if cfg.fault_every:
            self.schedule(self.rng.randint(0, cfg.fault_every * 2), ("fault",))
        if cfg.membership:
            self.schedule(1000, ("admin",))
        self.schedule(cfg.duration_ms, ("heal",))
        self.schedule(2000, ("logcheck",))
        end = cfg.duration_ms + cfg.drain_ms
        clients = {c.cid: c for c in self.clients}
        try:
            while self._events:
                t, _, ev = heapq.heappop(self._events)
                if t > end:
                    break
                self.now = t
                self._dispatch(ev, clients)
                if self.healing and all(c.stopped and c.op is None for c in self.clients):
                    break
            stuck = [c.cid for c in self.clients if c.op is not None]
            if stuck:
                raise InvariantViolation(
                    f"Liveness: clients {stuck} still waiting {cfg.drain_ms}ms after faults healed"
                )
            self._check_log_matching()
            res = lin.check(self.history)
            if not res.ok:
                error = res.report()
        except InvariantViolation as e:
            error = str(e)
        except Exception as e:  # an assertion inside a node is a finding too
            error = f"node crashed: {type(e).__name__}: {e}\n{traceback.format_exc()}"
        stats = dict(self.stats)
        stats["ops_total"] = len(self.history)
        stats["ops_unknown"] = sum(1 for o in self.history if o.output == lin.UNKNOWN)
        stats["ops_ok"] = stats["ops_total"] - stats["ops_unknown"]
        stats["max_term"] = max(n.raft.term for n in self.nodes.values())
        stats["virtual_ms"] = self.now
        return SimResult(self.seed, cfg, error is None, error, self.history, stats)

    def _dispatch(self, ev: tuple[Any, ...], clients: dict[str, SimClient]) -> None:
        kind = ev[0]
        if kind == "deliver":
            n = self.nodes[ev[1]]
            if not n.alive:
                return
            if n.frozen_until > self.now:
                self.schedule(n.frozen_until - self.now, ev)
                return
            tag, payload = ev[2]
            msg = codec.decode(json.loads(payload)) if tag == "raw" else payload
            n.raft.step(msg)
            n.pump()
        elif kind == "tick":
            n = self.nodes[ev[1]]
            if not n.alive or ev[2] != n.epoch:
                return
            if n.frozen_until > self.now:
                self.schedule(n.frozen_until - self.now, ev)
                return
            n.raft.tick()
            n.pump()
            self.schedule(n.tick_ms, ev)
        elif kind == "disk":
            n = self.nodes[ev[1]]
            if n.alive and ev[2] == n.epoch and n.disk_batch is not None:
                if n.frozen_until > self.now:
                    self.schedule(n.frozen_until - self.now, ev)
                    return
                n.disk_done()
        elif kind == "lazysync":
            n = self.nodes[ev[1]]
            self.lazy_sync_scheduled[ev[1]] = False
            if n.alive and ev[2] == n.epoch:
                n.storage.sync()
        elif kind == "creq":
            n = self.nodes[ev[1]]
            if not n.alive:
                return
            if n.frozen_until > self.now:
                self.schedule(n.frozen_until - self.now, ev)
                return
            n.core.submit(ev[2], ev[3])
            n.pump()
        elif kind == "cresp":
            cid, opnum, frm, resp = ev[1:]
            if cid == "admin":
                if "error" not in resp:
                    self.admin_pending = False
                return
            self._client_resp(clients[cid], opnum, frm, resp)
        elif kind == "cnext":
            self._client_next(clients[ev[1]])
        elif kind == "ctimeout":
            self._client_timeout(clients[ev[1]], ev[2], ev[3])
        elif kind == "cretry":
            c = clients[ev[1]]
            if c.op is not None and c.opnum == ev[2] and c.attempts == ev[3]:
                self._client_send(c)
        elif kind == "fault":
            self._fault()
            if not self.healing:
                self.schedule(self.rng.randint(1, self.cfg.fault_every * 2), ("fault",))
        elif kind == "bounce":
            n = self.nodes[ev[1]]
            if n.alive:
                n.crash(self.rng.random() < self.cfg.lose_unsynced)
                self.stats["crashes"] += 1
                self.schedule(self.rng.randint(1, 10), ("restart", ev[1]))
        elif kind == "restart":
            n = self.nodes[ev[1]]
            if not n.alive:
                n.start()
        elif kind == "admin":
            self._admin()
        elif kind == "admin_reset":
            self.admin_pending = False
        elif kind == "logcheck":
            self._check_log_matching()
            self.schedule(2000, ("logcheck",))
        elif kind == "heal":
            self.healing = True
            self.trace("HEAL: network healed, nodes restarted, clients draining")
            self.blocked = set()
            for n in self.nodes.values():
                n.frozen_until = 0
                if not n.alive:
                    n.start()
            for c in self.clients:
                if c.op is None:
                    c.stopped = True


def run_seed(seed: int, cfg: SimConfig, trace: bool = False) -> SimResult:
    sim = Simulator(seed, cfg, trace=trace)
    res = sim.run()
    if trace:
        res.stats["trace"] = sim.trace_log
    return res


def config_for(profile: str, broken: str | None = None, **overrides: Any) -> SimConfig:
    cfg = PROFILES[profile]
    if broken:
        cfg = replace(cfg, **BROKEN[broken])
    if overrides:
        cfg = replace(cfg, **overrides)
    return cfg
