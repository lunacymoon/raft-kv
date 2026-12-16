"""Peer-to-peer transport: persistent TCP connections carrying
length-prefixed JSON frames. Lossy by design: if a peer is unreachable or its
queue is full, messages are dropped; Raft retransmits."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import struct
from collections.abc import Callable

from ..raft import codec
from ..raft.messages import Message

log = logging.getLogger("raftkv.transport")
_LEN = struct.Struct(">I")
MAX_FRAME = 64 << 20
QUEUE_LIMIT = 4096


class Transport:
    def __init__(
        self,
        node_id: int,
        listen_port: int,
        peers: dict[int, tuple[str, int]],
        on_message: Callable[[Message], None],
    ) -> None:
        self.id = node_id
        self.port = listen_port
        self.peers = peers
        self.on_message = on_message
        self._queues: dict[int, asyncio.Queue[bytes]] = {}
        self._tasks: list[asyncio.Task[None]] = []
        self._server: asyncio.base_events.Server | None = None
        self._accepted: set[asyncio.StreamWriter] = set()
        self.dropped = 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._serve, "0.0.0.0", self.port)
        for pid in self.peers:
            if pid != self.id:
                self._queues[pid] = asyncio.Queue(QUEUE_LIMIT)
                self._tasks.append(asyncio.create_task(self._sender(pid)))

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        if self._server:
            self._server.close()
        # Server.close() leaves accepted connections open (before 3.13):
        # close them, or peers keep talking to a stopped node.
        for w in list(self._accepted):
            w.close()

    def send(self, m: Message) -> None:
        q = self._queues.get(m.dst)
        if q is None:
            return
        body = json.dumps(codec.encode(m), separators=(",", ":")).encode()
        try:
            q.put_nowait(_LEN.pack(len(body)) + body)
        except asyncio.QueueFull:
            self.dropped += 1

    async def _sender(self, pid: int) -> None:
        host, port = self.peers[pid]
        q = self._queues[pid]
        backoff = 0.05
        while True:
            try:
                _, writer = await asyncio.wait_for(asyncio.open_connection(host, port), 1.0)
            except (OSError, TimeoutError):
                # drop what accumulated while the peer is down
                while not q.empty():
                    q.get_nowait()
                    self.dropped += 1
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 1.0)
                continue
            backoff = 0.05
            try:
                while True:
                    frame = await q.get()
                    chunks = [frame]
                    while not q.empty() and len(chunks) < 256:
                        chunks.append(q.get_nowait())
                    writer.write(b"".join(chunks))
                    await asyncio.wait_for(writer.drain(), 2.0)
            except (OSError, TimeoutError) as e:
                log.debug("peer %s connection lost: %s", pid, e)
            finally:
                writer.close()
                with contextlib.suppress(Exception):
                    await writer.wait_closed()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._accepted.add(writer)
        try:
            while True:
                hdr = await reader.readexactly(_LEN.size)
                (n,) = _LEN.unpack(hdr)
                if n > MAX_FRAME:
                    break
                body = await reader.readexactly(n)
                msg = codec.decode(json.loads(body))
                if msg.dst == self.id:
                    self.on_message(msg)
        except (asyncio.IncompleteReadError, OSError, ValueError):
            pass
        finally:
            self._accepted.discard(writer)
            writer.close()
