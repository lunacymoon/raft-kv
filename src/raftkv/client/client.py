"""Async client with leader discovery, retries and exactly-once writes.

Each ``Client`` is one session: a random client id plus a sequence number
that increases once per *logical* write. Retries (after timeouts, leader
changes, dropped connections) reuse the same sequence number, so the server's
session table applies the write at most once and replays its original result.
A client must therefore have at most one write in flight; run many clients
for concurrency.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
import uuid
from typing import Any


class Unavailable(Exception):
    """The operation's outcome is unknown (it may or may not have happened)."""


class _Conn:
    def __init__(self, host: str, port: int) -> None:
        self.host, self.port = host, port
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None

    async def request(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        if self.writer is None:
            self.reader, self.writer = await asyncio.open_connection(self.host, self.port)
        assert self.reader is not None
        data = json.dumps(body).encode() if body is not None else b""
        self.writer.write(
            f"{method} {path} HTTP/1.1\r\nHost: {self.host}\r\n"
            f"Content-Length: {len(data)}\r\nContent-Type: application/json\r\n\r\n".encode()
            + data
        )
        await self.writer.drain()
        status_line = await self.reader.readline()
        if not status_line:
            raise ConnectionError("connection closed")
        status = int(status_line.split()[1])
        length = 0
        while True:
            h = await self.reader.readline()
            if h in (b"\r\n", b""):
                break
            name, _, value = h.decode().partition(":")
            if name.lower() == "content-length":
                length = int(value)
        payload = await self.reader.readexactly(length)
        return status, json.loads(payload) if payload else None

    def close(self) -> None:
        if self.writer is not None:
            with contextlib.suppress(Exception):
                self.writer.close()
        self.reader = self.writer = None


def parse_cluster(s: str) -> dict[int, str]:
    """``1=localhost:9101,2=localhost:9102`` -> {1: "localhost:9101", ...}"""
    out = {}
    for part in s.split(","):
        nid, addr = part.split("=")
        out[int(nid)] = addr
    return out


class Client:
    def __init__(
        self,
        cluster: dict[int, str],
        client_id: str | None = None,
        op_timeout: float = 10.0,
        attempt_timeout: float = 1.0,
    ) -> None:
        self.cluster = cluster
        self.cid = client_id or uuid.uuid4().hex[:12]
        self.seq = 0
        self.op_timeout = op_timeout
        self.attempt_timeout = attempt_timeout
        self.leader = min(cluster)
        self._conns: dict[int, _Conn] = {}

    def _conn(self, nid: int) -> _Conn:
        c = self._conns.get(nid)
        if c is None:
            host, port = self.cluster[nid].rsplit(":", 1)
            c = self._conns[nid] = _Conn(host, int(port))
        return c

    def _rotate(self) -> None:
        ids = sorted(self.cluster)
        self.leader = ids[(ids.index(self.leader) + 1) % len(ids)]

    async def _call(self, method: str, path: str, body: Any = None) -> dict[str, Any]:
        deadline = time.monotonic() + self.op_timeout
        backoff = 0.01
        while time.monotonic() < deadline:
            nid = self.leader
            conn = self._conn(nid)
            try:
                status, resp = await asyncio.wait_for(
                    conn.request(method, path, body), self.attempt_timeout
                )
            except (
                OSError,
                TimeoutError,
                ConnectionError,
                ValueError,
                asyncio.IncompleteReadError,
            ):
                conn.close()
                self._rotate()
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 0.2)
                continue
            if status == 200:
                return resp  # type: ignore[no-any-return]
            if status == 421:
                hint = resp.get("leader")
                if hint in self.cluster and hint != nid:
                    self.leader = hint
                else:
                    self._rotate()
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 0.2)
                continue
            if status in (400, 409):
                raise ValueError(resp)
            # 503 retry / 504 timeout: same node is fine, it may still be leader
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 0.2)
        raise Unavailable(f"{method} {path} did not complete within {self.op_timeout}s")

    def _session(self, body: dict[str, Any]) -> dict[str, Any]:
        self.seq += 1
        return {**body, "cid": self.cid, "seq": self.seq}

    async def get(self, key: str) -> str | None:
        r = await self._call("GET", f"/kv/{key}")
        return r["value"]  # type: ignore[no-any-return]

    async def put(self, key: str, value: str) -> None:
        await self._call("PUT", f"/kv/{key}", self._session({"value": value}))

    async def delete(self, key: str) -> bool:
        r = await self._call("DELETE", f"/kv/{key}", self._session({}))
        return bool(r["existed"])

    async def cas(self, key: str, expected: str | None, value: str) -> tuple[bool, str | None]:
        r = await self._call(
            "POST", f"/kv/{key}/cas", self._session({"expected": expected, "value": value})
        )
        return bool(r["swapped"]), r.get("cur", value if r["swapped"] else None)

    async def status(self, nid: int) -> dict[str, Any]:
        _, resp = await asyncio.wait_for(self._conn(nid).request("GET", "/status"), 1.0)
        return resp  # type: ignore[no-any-return]

    async def set_voters(self, voters: list[int]) -> dict[str, Any]:
        return await self._call("POST", "/admin/config", {"voters": voters})

    def close(self) -> None:
        for c in self._conns.values():
            c.close()
