"""Concurrent random workload against a real cluster; records a history and
checks it for linearizability.

    python -m raftkv.tools.workload --cluster 1=n1:9000,... --duration 60 \\
        --out /results/history.jsonl
"""

from __future__ import annotations

import argparse
import asyncio
import random
import sys
import time
import uuid

from ..check import linearizability as lin
from ..client.client import Client, Unavailable, parse_cluster


async def _client(
    i: int,
    cluster: dict[int, str],
    keys: int,
    until: float,
    rng: random.Random,
    t0: float,
    out: list[lin.Op],
    read_only: bool = False,
    prefix: str = "",
) -> None:
    c = Client(
        cluster, client_id=f"w{i}-{uuid.uuid4().hex[:8]}", op_timeout=5.0, attempt_timeout=1.5
    )
    c.leader = rng.choice(sorted(cluster))
    seen: dict[str, str | None] = {}
    n = 0
    try:
        while time.monotonic() < until:
            key = f"{prefix}k{rng.randrange(keys)}"
            r = 0.0 if read_only else rng.random()
            n += 1
            val = f"{c.cid}.{n}"
            if r < 0.4:
                op = lin.Op(c.cid, "get", key)
            elif r < 0.7:
                op = lin.Op(c.cid, "put", key, value=val)
            elif r < 0.9:
                exp = None if rng.random() < 0.2 else seen.get(key)
                op = lin.Op(c.cid, "cas", key, value=val, expected=exp)
            else:
                op = lin.Op(c.cid, "delete", key)
            op.call = time.monotonic() - t0
            try:
                if op.kind == "get":
                    op.output = await c.get(key)
                    seen[key] = op.output
                elif op.kind == "put":
                    await c.put(key, val)
                    op.output = True
                elif op.kind == "cas":
                    ok, cur = await c.cas(key, op.expected, val)
                    op.output = ok
                    if not ok:
                        seen[key] = cur
                else:
                    op.output = await c.delete(key)
                op.ret = time.monotonic() - t0
            except Unavailable:
                pass  # unknown outcome: ret stays +inf
            out.append(op)
    finally:
        c.close()


async def run(
    cluster: dict[int, str],
    clients: int,
    keys: int,
    duration: float,
    seed: int,
    readers: int = 0,
) -> list[lin.Op]:
    t0 = time.monotonic()
    rng = random.Random(seed)
    # fresh keys per run: the checker assumes every key starts absent
    prefix = f"r{uuid.uuid4().hex[:6]}-"
    history: list[lin.Op] = []
    await asyncio.gather(
        *[
            _client(
                i,
                cluster,
                keys,
                t0 + duration,
                random.Random(rng.random()),
                t0,
                history,
                read_only=i < readers,
                prefix=prefix,
            )
            for i in range(clients)
        ]
    )
    return history


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cluster", required=True)
    ap.add_argument("--clients", type=int, default=8)
    ap.add_argument("--keys", type=int, default=5)
    ap.add_argument(
        "--readers",
        type=int,
        default=3,
        help="how many of the clients only read (they stick to one node)",
    )
    ap.add_argument("--duration", type=float, default=30)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--out", default="history.jsonl")
    a = ap.parse_args()
    hist = asyncio.run(
        run(parse_cluster(a.cluster), a.clients, a.keys, a.duration, a.seed, a.readers)
    )
    lin.dump(hist, a.out)
    ok = sum(1 for o in hist if o.output != lin.UNKNOWN)
    print(f"workload: {len(hist)} ops ({ok} completed, {len(hist) - ok} unknown) -> {a.out}")
    t = time.monotonic()
    res = lin.check(hist)
    print(res.report())
    print(f"checked in {time.monotonic() - t:.1f}s")
    sys.exit(0 if res.ok else 1)


if __name__ == "__main__":
    main()
