"""A tiny synchronous cluster for scripting exact schedules against the pure
Raft core (no simulator, no randomness beyond seeded election timers)."""

from __future__ import annotations

import random
from collections.abc import Callable, Iterable

from raftkv.raft.messages import Entry, Message, Snapshot
from raftkv.raft.node import PersistentState, RaftConfig, RaftNode, Role
from raftkv.raft.storage import LogState


class Cluster:
    def __init__(self, n: int, **cfg: object) -> None:
        ids = tuple(range(1, n + 1))
        self.cfg = RaftConfig(**cfg)  # type: ignore[arg-type]
        self.nodes = {
            i: RaftNode(i, self.cfg, random.Random(i), self.fresh_state(ids)) for i in ids
        }
        self.applied: dict[int, dict[int, Entry]] = {i: {} for i in ids}
        self.disks = {i: LogState(ids) for i in ids}
        self.restores: dict[int, list[Snapshot]] = {i: [] for i in ids}
        self.dropped: list[Message] = []

    @staticmethod
    def fresh_state(voters: tuple[int, ...]) -> PersistentState:
        return PersistentState(0, None, Snapshot(0, 0, voters, None), ())

    def __getitem__(self, i: int) -> RaftNode:
        return self.nodes[i]

    def run(
        self,
        up: Iterable[int],
        drop: Callable[[Message], bool] = lambda m: False,
        max_rounds: int = 1000,
    ) -> None:
        """Deliver messages among ``up`` until quiescent."""
        up = set(up)
        for _ in range(max_rounds):
            msgs: list[Message] = []
            for i in sorted(up):
                r = self.nodes[i].take_ready()
                for op in r.storage_ops:
                    self.disks[i].apply(op)
                if r.restore is not None:
                    self.restores[i].append(r.restore)
                for e in r.committed:
                    self.applied[i][e.index] = e
                msgs += r.messages
            live = [m for m in msgs if m.dst in up and not drop(m)]
            self.dropped += [m for m in msgs if m not in live]
            if not live:
                return
            for m in live:
                self.nodes[m.dst].step(m)
        raise AssertionError("did not quiesce")

    def restart(self, i: int) -> None:
        """Crash node i (after its pending writes hit the disk) and restart it."""
        for op in self.nodes[i].take_ready().storage_ops:
            self.disks[i].apply(op)
        self.nodes[i] = RaftNode(i, self.cfg, random.Random(i * 31), self.disks[i].copy().state())

    def tick_until(
        self,
        i: int,
        role: Role,
        up: Iterable[int],
        drop: Callable[[Message], bool] = lambda m: False,
        limit: int = 500,
    ) -> None:
        for _ in range(limit):
            if self.nodes[i].role is role:
                return
            self.nodes[i].tick()
            self.run(up, drop)
        raise AssertionError(f"n{i} never became {role}")

    def leader(self) -> int | None:
        ls = [i for i, n in self.nodes.items() if n.role is Role.LEADER]
        return ls[0] if len(ls) == 1 else None

    def check_state_machine_safety(self) -> None:
        seen: dict[int, tuple[int, Entry]] = {}
        for nid, log in self.applied.items():
            for idx, e in log.items():
                if idx in seen and (seen[idx][1].term, seen[idx][1].data) != (e.term, e.data):
                    raise AssertionError(
                        f"index {idx}: n{seen[idx][0]} applied {seen[idx][1]}, n{nid} applied {e}"
                    )
                seen.setdefault(idx, (nid, e))
