"""Command-line client.

    raftkv put greeting hello
    raftkv get greeting
    raftkv cas greeting hello bonjour
    raftkv delete greeting
    raftkv status
    raftkv members 1,2,3,4        # single-server membership change

The cluster comes from --cluster or $RAFTKV_CLUSTER
(default: the docker compose cluster on localhost:9101-9105).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys

from .client import Client, Unavailable, parse_cluster

DEFAULT_CLUSTER = ",".join(f"{i}=localhost:910{i}" for i in range(1, 6))


async def _run(a: argparse.Namespace) -> int:
    c = Client(parse_cluster(a.cluster), op_timeout=a.timeout)
    try:
        if a.cmd == "get":
            print(json.dumps(await c.get(a.key)))
        elif a.cmd == "put":
            await c.put(a.key, a.value)
            print("OK")
        elif a.cmd == "delete":
            print("deleted" if await c.delete(a.key) else "not found")
        elif a.cmd == "cas":
            exp = None if a.expected == "-" else a.expected
            ok, cur = await c.cas(a.key, exp, a.value)
            print("swapped" if ok else f"not swapped (current: {json.dumps(cur)})")
            return 0 if ok else 2
        elif a.cmd == "status":
            for nid in sorted(c.cluster):
                try:
                    st = await c.status(nid)
                    print(
                        f"n{nid}: {st['role']:<13} term={st['term']:<4} "
                        f"commit={st['commit_index']:<7} applied={st['applied']:<7} "
                        f"snapshot={st['snapshot_index']:<7} voters={st['voters']}"
                    )
                except (OSError, TimeoutError, ValueError):
                    print(f"n{nid}: unreachable")
        elif a.cmd == "members":
            print(await c.set_voters([int(x) for x in a.voters.split(",")]))
    except Unavailable as e:
        print(f"unavailable: {e}", file=sys.stderr)
        return 1
    finally:
        c.close()
    return 0


def main() -> None:
    ap = argparse.ArgumentParser(
        prog="raftkv", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--cluster", default=os.environ.get("RAFTKV_CLUSTER", DEFAULT_CLUSTER))
    ap.add_argument("--timeout", type=float, default=10.0)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("get").add_argument("key")
    p = sub.add_parser("put")
    p.add_argument("key")
    p.add_argument("value")
    sub.add_parser("delete").add_argument("key")
    p = sub.add_parser("cas", help="cas KEY EXPECTED NEW  (EXPECTED '-' = key absent)")
    p.add_argument("key")
    p.add_argument("expected")
    p.add_argument("value")
    sub.add_parser("status")
    sub.add_parser("members").add_argument("voters", help="comma-separated voter ids")
    sys.exit(asyncio.run(_run(ap.parse_args())))


if __name__ == "__main__":
    main()
