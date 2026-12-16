"""Closed-loop load generator.

    python -m raftkv.tools.bench --cluster ... --clients 64 --duration 15 --mix put
    python -m raftkv.tools.bench --cluster ... --probe 60     # failover probe

``--probe`` runs one writer as fast as it can and reports every gap between
consecutive successful writes longer than 100 ms: while a script kills the
leader, each gap is the client-observed unavailability (detection + election
+ redirect).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import time

from ..client.client import Client, Unavailable, parse_cluster


def pct(xs: list[float], p: float) -> float:
    if not xs:
        return float("nan")
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(p / 100 * len(xs)))]


async def _find_leader(cluster: dict[int, str]) -> int:
    c = Client(cluster)
    try:
        for _ in range(100):
            for nid in sorted(cluster):
                try:
                    if (await c.status(nid))["role"] == "leader":
                        return nid
                except (OSError, TimeoutError, ValueError):
                    pass
            await asyncio.sleep(0.1)
    finally:
        c.close()
    raise RuntimeError("no leader")


async def bench(
    cluster: dict[int, str], clients: int, duration: float, mix: str, value_size: int, keys: int
) -> dict[str, object]:
    leader = await _find_leader(cluster)
    lat: list[float] = []
    errors = 0
    value = "x" * value_size
    warmup = 2.0
    t_start = time.monotonic()
    t_measure = t_start + warmup
    t_end = t_measure + duration

    async def worker(i: int) -> None:
        nonlocal errors
        rng = random.Random(i)
        c = Client(cluster, op_timeout=5.0)  # fresh random session id per run
        c.leader = leader
        try:
            while True:
                now = time.monotonic()
                if now >= t_end:
                    return
                key = f"key{rng.randrange(keys)}"
                read = mix == "get" or (mix == "mixed" and rng.random() < 0.5)
                try:
                    if read:
                        await c.get(key)
                    else:
                        await c.put(key, value)
                except Unavailable:
                    errors += 1
                    continue
                done = time.monotonic()
                if now >= t_measure:
                    lat.append(done - now)
        finally:
            c.close()

    await asyncio.gather(*[worker(i) for i in range(clients)])
    return {
        "mix": mix,
        "clients": clients,
        "ops": len(lat),
        "throughput": round(len(lat) / duration, 1),
        "p50_ms": round(pct(lat, 50) * 1000, 2),
        "p99_ms": round(pct(lat, 99) * 1000, 2),
        "p999_ms": round(pct(lat, 99.9) * 1000, 2),
        "errors": errors,
    }


async def probe(cluster: dict[int, str], duration: float) -> dict[str, object]:
    c = Client(cluster, op_timeout=30, attempt_timeout=0.15)
    c.leader = await _find_leader(cluster)
    end = time.monotonic() + duration
    last = time.monotonic()
    gaps = []
    n = 0
    try:
        while time.monotonic() < end:
            n += 1
            await c.put("probe", str(n))
            now = time.monotonic()
            if now - last > 0.1:
                gaps.append(round((now - last) * 1000, 1))
                print(f"gap {gaps[-1]} ms", flush=True)
            last = now
    finally:
        c.close()
    return {"writes": n, "gaps_ms": gaps}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cluster", required=True)
    ap.add_argument("--clients", type=int, default=32)
    ap.add_argument("--duration", type=float, default=15)
    ap.add_argument("--mix", choices=["put", "get", "mixed"], default="put")
    ap.add_argument("--value-size", type=int, default=100)
    ap.add_argument("--keys", type=int, default=1000)
    ap.add_argument("--probe", type=float, help="failover probe for N seconds")
    a = ap.parse_args()
    cluster = parse_cluster(a.cluster)
    if a.probe:
        out = asyncio.run(probe(cluster, a.probe))
    else:
        out = asyncio.run(bench(cluster, a.clients, a.duration, a.mix, a.value_size, a.keys))
    print(json.dumps(out))


if __name__ == "__main__":
    main()
