"""End-to-end: three real NodeServers in one event loop, talking over TCP,
persisting with fsync to a temp dir. Kill the leader, keep writing, restart
it from disk, check the history."""

from __future__ import annotations

import asyncio
import contextlib
import socket
from pathlib import Path

from raftkv.check import linearizability as lin
from raftkv.client.client import Client
from raftkv.kv.core import CoreOptions
from raftkv.raft.node import RaftConfig
from raftkv.server.node_server import NodeServer, ServerConfig


def _free_ports(n: int) -> list[int]:
    socks, ports = [], []
    for _ in range(n):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        socks.append(s)
        ports.append(s.getsockname()[1])
    for s in socks:
        s.close()
    return ports


class LocalCluster:
    def __init__(self, tmp: Path, n: int = 3) -> None:
        ports = _free_ports(2 * n)
        self.raft_ports = {i + 1: ports[i] for i in range(n)}
        self.http_ports = {i + 1: ports[n + i] for i in range(n)}
        self.tmp = tmp
        self.servers: dict[int, NodeServer] = {}
        self.tasks: dict[int, asyncio.Task[None]] = {}

    def cluster(self) -> dict[int, str]:
        return {i: f"127.0.0.1:{p}" for i, p in self.http_ports.items()}

    async def start(self, i: int) -> None:
        cfg = ServerConfig(
            node_id=i,
            peers={j: ("127.0.0.1", p) for j, p in self.raft_ports.items()},
            raft_port=self.raft_ports[i],
            client_port=self.http_ports[i],
            data_dir=str(self.tmp / f"n{i}"),
            tick_ms=5,
            raft=RaftConfig(),
            core=CoreOptions(snapshot_every=50),  # exercise compaction
        )
        srv = NodeServer(cfg)
        self.servers[i] = srv
        self.tasks[i] = asyncio.create_task(srv.run())
        await asyncio.sleep(0.05)

    async def kill(self, i: int) -> None:
        t = self.tasks.pop(i)
        t.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await t
        del self.servers[i]

    async def leader(self) -> int:
        for _ in range(400):
            ls = [i for i, s in self.servers.items() if s.is_leader]
            if len(ls) == 1:
                return ls[0]
            await asyncio.sleep(0.01)
        raise AssertionError("no leader")


async def _scenario(tmp: Path) -> list[lin.Op]:
    lc = LocalCluster(tmp)
    for i in (1, 2, 3):
        await lc.start(i)
    hist: list[lin.Op] = []
    loop = asyncio.get_running_loop()
    t0 = loop.time()
    stop = asyncio.Event()

    async def worker(w: int) -> None:
        c = Client(lc.cluster(), op_timeout=5, attempt_timeout=0.3)
        n = 0
        try:
            while not stop.is_set():
                n += 1
                key = f"k{n % 3}"
                if n % 3 == 0:
                    op = lin.Op(c.cid, "get", key, call=loop.time() - t0)
                    op.output = await c.get(key)
                else:
                    op = lin.Op(c.cid, "put", key, value=f"{w}.{n}", call=loop.time() - t0)
                    await c.put(key, f"{w}.{n}")
                    op.output = True
                op.ret = loop.time() - t0
                hist.append(op)
        finally:
            c.close()

    workers = [asyncio.create_task(worker(w)) for w in range(4)]
    await asyncio.sleep(0.5)
    old = await lc.leader()
    await lc.kill(old)
    await asyncio.sleep(1.0)
    new = await lc.leader()
    assert new != old
    await lc.start(old)  # restart from its data dir
    await asyncio.sleep(1.0)
    stop.set()
    await asyncio.gather(*workers)
    # the restarted node caught up (possibly via snapshot)
    leader_commit = lc.servers[await lc.leader()].raft.commit_index
    for _ in range(200):
        if lc.servers[old].core.kv.applied_index >= leader_commit:
            break
        await asyncio.sleep(0.01)
    assert lc.servers[old].core.kv.applied_index >= leader_commit
    for i in list(lc.tasks):
        await lc.kill(i)
    return hist


def test_real_cluster_survives_leader_crash(tmp_path: Path) -> None:
    hist = asyncio.run(_scenario(tmp_path))
    assert len(hist) > 100
    res = lin.check(hist)
    assert res.ok, res.report()
