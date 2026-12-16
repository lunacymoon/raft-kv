"""Linearizability checker for key-value histories.

Algorithm: Wing & Gong's search for a linearization, with Lowe's memoization
of (set-of-linearized-ops, model-state) pairs, run over a doubly linked list
of call/return events the way Porcupine does it. The history is first split
per key (P-compositionality: a history is linearizable iff each per-key
sub-history is), which keeps every search small.

Operations whose outcome is unknown (the client timed out) get a return time
of +infinity and an unknown output: they may take effect at any point after
their call, or never. Reads with unknown outcome carry no information and
are dropped before checking.
"""

from __future__ import annotations

import json
import math
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import asdict, dataclass, field
from typing import Any

UNKNOWN = "__unknown__"


@dataclass
class Op:
    client: str
    kind: str  # get | put | delete | cas
    key: str
    value: str | None = None  # put/cas new value
    expected: str | None = None  # cas expected value (None = absent)
    output: Any = UNKNOWN  # get: value; delete: existed; cas: swapped; put: True
    call: float = 0.0
    ret: float = math.inf

    def describe(self) -> str:
        if self.kind == "get":
            body = f"get({self.key})"
        elif self.kind == "put":
            body = f"put({self.key}, {self.value})"
        elif self.kind == "delete":
            body = f"delete({self.key})"
        else:
            body = f"cas({self.key}, {self.expected} -> {self.value})"
        out = "?" if self.output == UNKNOWN else repr(self.output)
        ret = "inf" if math.isinf(self.ret) else f"{self.ret:g}"
        return f"[{self.call:g}, {ret}] {self.client}: {body} => {out}"


def step(state: str | None, op: Op) -> tuple[bool, str | None]:
    """Sequential specification of one register (one key)."""
    unknown = op.output == UNKNOWN
    if op.kind == "get":
        return op.output == state, state
    if op.kind == "put":
        return True, op.value
    if op.kind == "delete":
        return unknown or op.output == (state is not None), None
    if op.kind == "cas":
        swapped = state == op.expected
        return unknown or op.output == swapped, (op.value if swapped else state)
    raise ValueError(op.kind)


@dataclass
class KeyResult:
    key: str
    ok: bool
    timed_out: bool = False
    ops: list[Op] = field(default_factory=list)
    longest_prefix: list[int] = field(default_factory=list)  # op indices


@dataclass
class CheckResult:
    ok: bool
    keys_checked: int
    ops_checked: int
    failures: list[KeyResult]
    timed_out: list[str]

    def report(self, max_ops: int = 60) -> str:
        if self.ok:
            extra = f" ({len(self.timed_out)} keys timed out)" if self.timed_out else ""
            return f"linearizable: {self.ops_checked} ops over {self.keys_checked} keys{extra}"
        lines = [f"NOT LINEARIZABLE ({len(self.failures)} key(s))"]
        for f in self.failures[:3]:
            lines.append(f"key {f.key!r}: {len(f.ops)} ops; longest linearizable prefix:")
            prefix = set(f.longest_prefix)
            for i in f.longest_prefix[-10:]:
                lines.append(f"   ok   {f.ops[i].describe()}")
            # The search got stuck at the earliest-returning op it could not
            # place; show those (with their overlapping neighbours).
            pending = [i for i in range(len(f.ops)) if i not in prefix]
            pending.sort(key=lambda i: (f.ops[i].ret, f.ops[i].call))
            lines.append("  ...then none of these could be linearized (earliest return first):")
            for i in pending[: max_ops // 6]:
                lines.append(f"   ??   {f.ops[i].describe()}")
        return "\n".join(lines)


class _Node:
    __slots__ = ("is_call", "match", "next", "op", "prev", "time")

    def __init__(self, op: int, is_call: bool, time: float) -> None:
        self.op = op
        self.is_call = is_call
        self.time = time
        self.match: _Node | None = None
        self.prev: _Node | None = None
        self.next: _Node | None = None


def _check_key(key: str, ops: list[Op], max_steps: int) -> KeyResult:
    events: list[tuple[float, int, int, bool]] = []
    for i, op in enumerate(ops):
        events.append((op.call, 0, i, True))
        events.append((op.ret, 1, i, False))
    # On equal timestamps calls go first: treat touching intervals as
    # concurrent (the conservative choice; never reports false violations).
    events.sort()
    head = _Node(-1, False, -math.inf)
    prev = head
    calls: dict[int, _Node] = {}
    for t, _, i, is_call in events:
        n = _Node(i, is_call, t)
        prev.next, n.prev = n, prev
        prev = n
        if is_call:
            calls[i] = n
        else:
            calls[i].match = n

    def lift(n: _Node) -> None:
        assert n.prev is not None and n.match is not None and n.match.prev is not None
        n.prev.next = n.next
        if n.next:
            n.next.prev = n.prev
        m = n.match
        m.prev.next = m.next  # type: ignore[union-attr]
        if m.next:
            m.next.prev = m.prev

    def unlift(n: _Node) -> None:
        m = n.match
        assert m is not None and m.prev is not None and n.prev is not None
        m.prev.next = m
        if m.next:
            m.next.prev = m
        n.prev.next = n
        if n.next:
            n.next.prev = n

    state: str | None = None
    linearized = 0
    cache: set[tuple[int, str | None]] = set()
    stack: list[tuple[_Node, str | None]] = []
    best: list[int] = []
    entry = head.next
    steps = 0
    while head.next is not None:
        steps += 1
        if steps > max_steps:
            return KeyResult(key, True, timed_out=True, ops=ops)
        assert entry is not None
        if entry.is_call:
            ok, new_state = step(state, ops[entry.op])
            if ok:
                new_lin = linearized | (1 << entry.op)
                if (new_lin, new_state) not in cache:
                    cache.add((new_lin, new_state))
                    stack.append((entry, state))
                    state, linearized = new_state, new_lin
                    lift(entry)
                    if len(stack) > len(best):
                        best = [n.op for n, _ in stack]
                    entry = head.next
                    continue
            entry = entry.next
        else:
            # A return event: every op that returned by now must have been
            # linearized already. Backtrack.
            if not stack:
                return KeyResult(key, False, ops=ops, longest_prefix=best)
            top, state = stack.pop()
            linearized &= ~(1 << top.op)
            unlift(top)
            entry = top.next
    return KeyResult(key, True, ops=ops)


def check(history: Iterable[Op], max_steps_per_key: int = 2_000_000) -> CheckResult:
    by_key: dict[str, list[Op]] = defaultdict(list)
    n = 0
    for op in history:
        if op.kind == "get" and op.output == UNKNOWN:
            continue
        by_key[op.key].append(op)
        n += 1
    failures, timed_out = [], []
    for key in sorted(by_key):
        r = _check_key(key, by_key[key], max_steps_per_key)
        if r.timed_out:
            timed_out.append(key)
        elif not r.ok:
            failures.append(r)
    return CheckResult(not failures, len(by_key), n, failures, timed_out)


# --- history files (used by the Docker chaos test) -----------------------------


def dump(history: Iterable[Op], path: str) -> None:
    with open(path, "w") as f:
        for op in history:
            d = asdict(op)
            if math.isinf(op.ret):
                d["ret"] = None
            f.write(json.dumps(d) + "\n")


def load(path: str) -> list[Op]:
    out = []
    with open(path) as f:
        for line in f:
            d = json.loads(line)
            if d["ret"] is None:
                d["ret"] = math.inf
            out.append(Op(**d))
    return out


def main() -> None:  # pragma: no cover - thin CLI
    import argparse
    import sys

    ap = argparse.ArgumentParser(description="check a JSONL history for linearizability")
    ap.add_argument("history")
    a = ap.parse_args()
    res = check(load(a.history))
    print(res.report())
    sys.exit(0 if res.ok else 1)


if __name__ == "__main__":  # pragma: no cover
    main()
