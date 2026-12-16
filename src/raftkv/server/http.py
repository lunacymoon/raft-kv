"""A deliberately tiny HTTP/1.1 server (keep-alive, JSON bodies) on asyncio
streams, so the project has zero runtime dependencies."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

Handler = Callable[[str, str, dict[str, list[str]], Any], Awaitable[tuple[int, Any]]]

_REASONS = {
    200: "OK",
    400: "Bad Request",
    404: "Not Found",
    409: "Conflict",
    421: "Misdirected Request",
    500: "Internal Server Error",
    503: "Service Unavailable",
    504: "Gateway Timeout",
}


class HttpServer:
    def __init__(
        self, server: asyncio.base_events.Server, conns: set[asyncio.StreamWriter]
    ) -> None:
        self.server = server
        self.conns = conns

    def close(self) -> None:
        self.server.close()
        for w in list(self.conns):
            w.close()


async def serve(handler: Handler, host: str, port: int) -> HttpServer:
    conns: set[asyncio.StreamWriter] = set()

    async def conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        conns.add(writer)
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                method, target, _ = line.decode("latin-1").split(" ", 2)
                length = 0
                keep_alive = True
                while True:
                    h = await reader.readline()
                    if h in (b"\r\n", b"\n", b""):
                        break
                    name, _, value = h.decode("latin-1").partition(":")
                    lname = name.strip().lower()
                    if lname == "content-length":
                        length = int(value.strip())
                    elif lname == "connection" and value.strip().lower() == "close":
                        keep_alive = False
                body = await reader.readexactly(length) if length else b""
                url = urlsplit(target)
                try:
                    payload = json.loads(body) if body else None
                    status, out = await handler(
                        method, unquote(url.path), parse_qs(url.query), payload
                    )
                except json.JSONDecodeError:
                    status, out = 400, {"error": "bad json"}
                data = json.dumps(out).encode()
                writer.write(
                    f"HTTP/1.1 {status} {_REASONS.get(status, 'OK')}\r\n"
                    f"Content-Type: application/json\r\nContent-Length: {len(data)}\r\n"
                    f"Connection: {'keep-alive' if keep_alive else 'close'}\r\n\r\n".encode()
                    + data
                )
                await writer.drain()
                if not keep_alive:
                    break
        except (asyncio.IncompleteReadError, ConnectionError, ValueError):
            pass
        finally:
            conns.discard(writer)
            writer.close()

    return HttpServer(await asyncio.start_server(conn, host, port), conns)
