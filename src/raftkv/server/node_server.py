"""The real (asyncio) driver around RaftNode + ServerCore.

Same contract as the simulator's driver: everything a step produced is
released (messages sent, entries applied, clients answered) only after the
storage ops of that step and all earlier steps are fsynced.

Group commit: the I/O loop takes *all* pending Ready batches, writes them with
one fsync on a worker thread, and meanwhile the event loop keeps stepping the
Raft core. With ``batch=False`` every event is persisted and fsynced inline
before the next one is processed (the naive design; kept for benchmarks).
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import random
import time
from dataclasses import dataclass, field
from typing import Any

from ..kv.core import CoreOptions, ServerCore
from ..raft.messages import Message, Ready
from ..raft.node import RaftConfig, RaftNode, Role
from ..raft.storage import FileStorage
from . import http
from .transport import Transport

log = logging.getLogger("raftkv.server")


@dataclass
class ServerConfig:
    node_id: int
    peers: dict[int, tuple[str, int]]  # raft addresses of the initial voters (incl. self)
    raft_port: int
    client_port: int
    data_dir: str
    join: bool = False  # start with no voters; wait to be added
    initial_voters: list[int] = field(default_factory=list)
    tick_ms: int = 10
    fsync: bool = True
    batch: bool = True
    request_timeout: float = 3.0
    raft: RaftConfig = field(default_factory=RaftConfig)
    core: CoreOptions = field(default_factory=lambda: CoreOptions(snapshot_every=10_000))


class NodeServer:
    def __init__(self, cfg: ServerConfig) -> None:
        self.cfg = cfg
        self.storage = FileStorage(cfg.data_dir, fsync=cfg.fsync)
        if not self.storage.exists():
            self.storage.bootstrap(() if cfg.join else (cfg.initial_voters or sorted(cfg.peers)))
        state = self.storage.load()
        rng = random.Random(f"{cfg.node_id}-{time.time_ns()}")
        self.raft = RaftNode(cfg.node_id, cfg.raft, rng, state)
        self.core = ServerCore(self.raft, cfg.core, state.snapshot.data)
        self.transport = Transport(cfg.node_id, cfg.raft_port, cfg.peers, self._on_message)
        self._waiters: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self._tokens = itertools.count(1)
        self._wake = asyncio.Event()
        self._last_role = self.raft.role
        self.stats = {"fsync_batches": 0, "readies": 0}
        log.info(
            "node %s loaded term=%s snapshot=%s entries=%s",
            cfg.node_id,
            state.term,
            state.snapshot.index,
            len(state.entries),
        )

    # ------------------------------------------------------------- events
    def _on_message(self, m: Message) -> None:
        self.raft.step(m)
        self._after_step()

    def _after_step(self) -> None:
        for tok, resp in self.core.take_immediate():
            self._resolve(tok, resp)
        if self.raft.role is not self._last_role:
            log.info(
                "node %s is now %s (term %s)",
                self.cfg.node_id,
                self.raft.role.value,
                self.raft.term,
            )
            self._last_role = self.raft.role
        if not self.raft.has_ready():
            return
        if self.cfg.batch:
            self._wake.set()
        else:
            ready = self.raft.take_ready()
            self.storage.write(ready.storage_ops)
            self.storage.sync()  # blocks the event loop: that is the point
            self.stats["fsync_batches"] += 1
            self._release([ready])

    def _resolve(self, tok: int, resp: dict[str, Any]) -> None:
        fut = self._waiters.pop(tok, None)
        if fut is not None and not fut.done():
            fut.set_result(resp)

    def _release(self, batch: list[Ready]) -> None:
        for r in batch:
            for m in r.messages:
                self.transport.send(m)
            for tok, resp in self.core.release(r):
                self._resolve(tok, resp)
        if self.raft.has_ready():
            self._after_step()

    async def _tick_loop(self) -> None:
        interval = self.cfg.tick_ms / 1000
        nxt = time.monotonic()
        while True:
            nxt += interval
            now = time.monotonic()
            if nxt < now - interval:
                # The loop stalled. Do not replay the missed ticks back to back:
                # a burst of ticks would expire election timers without giving
                # the peers' (already queued) heartbeats a chance to be read.
                nxt = now
            await asyncio.sleep(max(0.0, nxt - now))
            self.raft.tick()
            self._after_step()

    async def _io_loop(self) -> None:
        while True:
            await self._wake.wait()
            self._wake.clear()
            batch = []
            while self.raft.has_ready():
                batch.append(self.raft.take_ready())
            if not batch:
                continue
            ops = [op for r in batch for op in r.storage_ops]
            if ops:
                await asyncio.to_thread(self._persist, ops)
                self.stats["fsync_batches"] += 1
            self.stats["readies"] += len(batch)
            self._release(batch)

    def _persist(self, ops: list[Any]) -> None:
        self.storage.write(ops)
        self.storage.sync()

    # ------------------------------------------------------------ clients
    async def request(self, req: dict[str, Any]) -> dict[str, Any]:
        tok = next(self._tokens)
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._waiters[tok] = fut
        self.core.submit(tok, req)
        self._after_step()
        try:
            return await asyncio.wait_for(fut, self.cfg.request_timeout)
        except TimeoutError:
            self._waiters.pop(tok, None)
            return {"error": "timeout"}

    async def _http(
        self, method: str, path: str, query: dict[str, list[str]], body: Any
    ) -> tuple[int, Any]:
        body = body or {}
        parts = [p for p in path.split("/") if p]
        req: dict[str, Any]
        if parts[:1] == ["kv"] and len(parts) >= 2:
            key = parts[1]
            if method == "GET" and len(parts) == 2:
                req = {"op": "get", "k": key}
            elif method == "PUT" and len(parts) == 2:
                req = {"op": "put", "k": key, "v": body.get("value")}
            elif method == "DELETE" and len(parts) == 2:
                req = {"op": "delete", "k": key}
            elif method == "POST" and parts[2:] == ["cas"]:
                req = {"op": "cas", "k": key, "exp": body.get("expected"), "v": body.get("value")}
            else:
                return 404, {"error": "not found"}
            if req["op"] != "get" and "cid" in body:
                req["cid"], req["seq"] = str(body["cid"]), int(body["seq"])
        elif path == "/status" and method == "GET":
            st = self.raft.status()
            st["fsync_batches"] = self.stats["fsync_batches"]
            st["dropped_msgs"] = self.transport.dropped
            return 200, st
        elif path == "/admin/config" and method == "POST":
            req = {"op": "config", "voters": [int(v) for v in body["voters"]]}
        else:
            return 404, {"error": "not found"}
        resp = await self.request(req)
        err = resp.get("error")
        if err is None:
            return 200, resp
        if err == "not_leader":
            return 421, resp
        if err == "timeout":
            return 504, resp
        if err == "rejected":
            return 400, resp
        if err == "stale_request":
            return 409, resp  # session seq went backwards: a client bug, never retry
        return 503, resp

    # --------------------------------------------------------------- main
    async def run(self) -> None:
        await self.transport.start()
        server = await http.serve(self._http, "0.0.0.0", self.cfg.client_port)
        log.info(
            "node %s raft=:%s http=:%s fsync=%s batch=%s",
            self.cfg.node_id,
            self.cfg.raft_port,
            self.cfg.client_port,
            self.cfg.fsync,
            self.cfg.batch,
        )
        tasks = [asyncio.create_task(self._tick_loop()), asyncio.create_task(self._io_loop())]
        try:
            await asyncio.gather(*tasks)
        finally:
            server.close()
            for t in tasks:
                t.cancel()
            await self.transport.stop()
            self.storage.close()

    @property
    def is_leader(self) -> bool:
        return self.raft.role is Role.LEADER
