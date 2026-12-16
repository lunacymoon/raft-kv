"""raftkv-server entry point.

    raftkv-server --id 1 --peers 1=n1:7000,2=n2:7000,3=n3:7000 \\
                  --client-port 9000 --data-dir /data
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os

from ..kv.core import CoreOptions
from ..raft.node import RaftConfig
from .node_server import NodeServer, ServerConfig


def parse_peers(s: str) -> dict[int, tuple[str, int]]:
    out = {}
    for part in s.split(","):
        nid, addr = part.split("=")
        host, port = addr.rsplit(":", 1)
        out[int(nid)] = (host, int(port))
    return out


def _env_flag(name: str) -> bool:
    return os.environ.get(name, "").lower() in ("1", "true", "yes")


def main() -> None:
    ap = argparse.ArgumentParser(prog="raftkv-server")
    ap.add_argument("--id", type=int, required=True)
    ap.add_argument("--peers", required=True, help="id=host:raftport,... (all nodes)")
    ap.add_argument("--client-port", type=int, default=9000)
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--voters", help="initial voter ids, e.g. 1,2,3 (default: every peer)")
    ap.add_argument("--join", action="store_true", help="start as a non-voter, wait to be added")
    ap.add_argument("--tick-ms", type=int, default=10)
    ap.add_argument("--no-fsync", action="store_true", default=_env_flag("RAFTKV_NO_FSYNC"))
    ap.add_argument("--no-batch", action="store_true", default=_env_flag("RAFTKV_NO_BATCH"))
    ap.add_argument("--snapshot-every", type=int, default=10_000)
    ap.add_argument(
        "--unsafe-leader-local-reads",
        action="store_true",
        default=_env_flag("RAFTKV_UNSAFE_LEADER_LOCAL_READS"),
        help="BROKEN on purpose: serve reads without ReadIndex",
    )
    ap.add_argument(
        "--no-check-quorum",
        action="store_true",
        default=_env_flag("RAFTKV_NO_CHECK_QUORUM"),
        help="leaders do not step down when they lose contact with a majority",
    )
    ap.add_argument("--log-level", default="INFO")
    a = ap.parse_args()
    logging.basicConfig(level=a.log_level, format="%(asctime)s %(name)s %(message)s")

    peers = parse_peers(a.peers)
    cfg = ServerConfig(
        node_id=a.id,
        peers=peers,
        raft_port=peers[a.id][1],
        client_port=a.client_port,
        data_dir=a.data_dir,
        join=a.join,
        initial_voters=[int(v) for v in a.voters.split(",")] if a.voters else sorted(peers),
        tick_ms=a.tick_ms,
        fsync=not a.no_fsync,
        batch=not a.no_batch,
        raft=RaftConfig(check_quorum=not a.no_check_quorum),
        core=CoreOptions(
            snapshot_every=a.snapshot_every, unsafe_leader_local_reads=a.unsafe_leader_local_reads
        ),
    )
    asyncio.run(NodeServer(cfg).run())


if __name__ == "__main__":
    main()
