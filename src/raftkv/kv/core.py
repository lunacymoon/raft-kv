"""Sans-I/O glue between client requests, the Raft core and the KV state
machine. Shared by the simulator driver and the asyncio server driver.

A driver does, in a loop::

    core.submit(token, request) / node.step(msg) / node.tick()
    ready = core.take_ready()           # if core.has_ready()
    storage.write(ready.storage_ops); storage.sync()
    send(ready.messages)
    for token, response in core.release(ready): reply(token, response)

Nothing produced by a step leaves the process before ``sync`` returns. That
single rule gives "persist before you speak" for votes, log entries and
acknowledgements ([INV-PERSIST-BEFORE-SEND]).
"""

from __future__ import annotations

import itertools
from dataclasses import dataclass
from typing import Any

from ..raft.messages import EntryKind, Ready
from ..raft.node import NotLeader, RaftNode, Role
from .state_machine import KVStateMachine

Token = Any
Response = dict[str, Any]


@dataclass(frozen=True)
class CoreOptions:
    snapshot_every: int = 1000  # compact the log every N applied entries
    # --- deliberately broken variants ---
    unsafe_local_reads: bool = False  # serve GET from local state, no ReadIndex
    unsafe_no_dedup: bool = False  # disable exactly-once session table
    # a leader serves GET from local state without confirming it is still the
    # leader (no ReadIndex round, no lease): stale after being deposed
    unsafe_leader_local_reads: bool = False


class ServerCore:
    def __init__(self, node: RaftNode, opts: CoreOptions, kv_snapshot: Any = None) -> None:
        self.node = node
        self.opts = opts
        self.kv = KVStateMachine(dedup=not opts.unsafe_no_dedup)
        self.kv.restore(node.snap.index, kv_snapshot)
        self._pending_writes: dict[int, tuple[Token, int]] = {}
        self._pending_reads: dict[int, tuple[Token, str]] = {}
        self._reads_ready: list[tuple[int, int]] = []  # (index, read_id)
        self._read_ids = itertools.count(1)
        self._immediate: list[tuple[Token, Response]] = []
        self.applied_entries: list[Any] = []  # observer hook (simulator)

    # ------------------------------------------------------------ requests
    def _not_leader(self) -> Response:
        return {"error": "not_leader", "leader": self.node.leader_id}

    def submit(self, token: Token, req: dict[str, Any]) -> None:
        op = req.get("op")
        try:
            if op == "get":
                if self.opts.unsafe_local_reads:
                    self._immediate.append((token, {"ok": True, "value": self.kv.get(req["k"])}))
                    return
                if (
                    self.opts.unsafe_leader_local_reads
                    and self.node.role is Role.LEADER
                    and self.node.term_at(self.node.commit_index) == self.node.term
                    and self.kv.applied_index >= self.node.commit_index
                ):
                    self._immediate.append((token, {"ok": True, "value": self.kv.get(req["k"])}))
                    return
                rid = next(self._read_ids)
                self.node.read_index(rid)
                self._pending_reads[rid] = (token, req["k"])
            elif op in ("put", "delete", "cas"):
                if self.node.role is not Role.LEADER:
                    raise NotLeader(self.node.leader_id)
                cid, seq = req.get("cid"), req.get("seq")
                if cid is not None and seq is not None:
                    cached = self.kv.cached_result(cid, seq)
                    if cached is not None:
                        self._immediate.append((token, cached))
                        return
                cmd = {k: req[k] for k in ("op", "k", "v", "exp", "cid", "seq") if k in req}
                idx = self.node.propose(cmd)
                self._pending_writes[idx] = (token, self.node.term)
            elif op == "config":
                idx = self.node.propose_config(tuple(req["voters"]))
                self._pending_writes[idx] = (token, self.node.term)
            elif op == "status":
                self._immediate.append((token, {"ok": True, **self.node.status()}))
            else:
                self._immediate.append((token, {"error": f"bad op {op!r}"}))
        except NotLeader:
            self._immediate.append((token, self._not_leader()))
        except ValueError as e:
            self._immediate.append((token, {"error": "rejected", "reason": str(e)}))

    # --------------------------------------------------------------- ready
    def has_ready(self) -> bool:
        return self.node.has_ready() or bool(self._immediate)

    def take_ready(self) -> Ready:
        return self.node.take_ready()

    def take_immediate(self) -> list[tuple[Token, Response]]:
        out, self._immediate = self._immediate, []
        return out

    def release(self, ready: Ready) -> list[tuple[Token, Response]]:
        """Call after ``ready.storage_ops`` are durable and messages are sent."""
        out: list[tuple[Token, Response]] = []
        if ready.restore is not None:
            s = ready.restore
            self.kv.restore(s.index, s.data)
            # any write waiting at or below the snapshot has an unknown fate
            for idx in [i for i in self._pending_writes if i <= s.index]:
                tok, _ = self._pending_writes.pop(idx)
                out.append((tok, {"error": "retry"}))
        for e in ready.committed:
            if e.index <= self.kv.applied_index:
                continue  # covered by a snapshot restored in this batch
            if e.kind is EntryKind.COMMAND:
                res = self.kv.apply(e.index, e.data)
            else:
                self.kv.skip(e.index)
                res = {"ok": True}
            self.applied_entries.append(e)
            waiting = self._pending_writes.pop(e.index, None)
            if waiting is not None:
                tok, term = waiting
                out.append((tok, res if e.term == term else {"error": "retry"}))
        for rs in ready.read_states:
            self._reads_ready.append((rs.index, rs.read_id))
        for rid in ready.dropped_reads:
            pr = self._pending_reads.pop(rid, None)
            if pr is not None:
                out.append((pr[0], self._not_leader()))
        if ready.lost_leadership:
            # Proposals may still commit under the next leader; the client
            # must retry with the same (cid, seq) and dedup will sort it out.
            for tok, _ in self._pending_writes.values():
                out.append((tok, {"error": "retry"}))
            self._pending_writes.clear()
        if self._reads_ready:
            still = []
            for idx, rid in self._reads_ready:
                pr = self._pending_reads.pop(rid, None)
                if pr is None:
                    continue
                if idx <= self.kv.applied_index:
                    out.append((pr[0], {"ok": True, "value": self.kv.get(pr[1])}))
                else:
                    self._pending_reads[rid] = pr
                    still.append((idx, rid))
            self._reads_ready = still
        # log compaction
        applied = self.kv.applied_index
        if applied - self.node.snap.index >= self.opts.snapshot_every:
            self.node.compact(applied, self.kv.snapshot())
        return out

    def fail_all(self) -> list[tuple[Token, Response]]:
        out = [(t, {"error": "retry"}) for t, _ in self._pending_writes.values()]
        out += [(t, {"error": "retry"}) for t, _ in self._pending_reads.values()]
        self._pending_writes.clear()
        self._pending_reads.clear()
        self._reads_ready.clear()
        return out
