"""The replicated key-value state machine.

Commands are plain dicts (they travel through the Raft log as JSON)::

    {"op": "put",    "k": key, "v": value,               "cid": client, "seq": n}
    {"op": "delete", "k": key,                           "cid": client, "seq": n}
    {"op": "cas",    "k": key, "exp": old|None, "v": new, "cid": client, "seq": n}

Exactly-once semantics: every mutating command carries ``(cid, seq)``. The
state machine remembers, per client, the highest ``seq`` applied and its
result. A retried command (same ``seq``) returns the remembered result instead
of executing again. The session table is part of the snapshot, so dedup
survives log compaction, InstallSnapshot and restarts.
"""

from __future__ import annotations

from typing import Any

Result = dict[str, Any]


class KVStateMachine:
    def __init__(self, dedup: bool = True) -> None:
        self.data: dict[str, str] = {}
        self.sessions: dict[str, list[Any]] = {}  # cid -> [seq, result]
        self.applied_index = 0
        self.dedup = dedup  # False only for the deliberately broken variant

    def apply(self, index: int, cmd: dict[str, Any]) -> Result:
        assert index == self.applied_index + 1, (index, self.applied_index)
        self.applied_index = index
        cid, seq = cmd.get("cid"), cmd.get("seq")
        if self.dedup and cid is not None:
            sess = self.sessions.get(cid)
            if sess is not None and seq <= sess[0]:
                if seq == sess[0]:
                    res: Result = sess[1]  # [INV-EXACTLY-ONCE] duplicate: replay
                    return res
                return {"error": "stale_request"}
        res = self._execute(cmd)
        if cid is not None:
            self.sessions[cid] = [seq, res]
        return res

    def skip(self, index: int) -> None:
        """Advance over a non-command entry (no-op / config)."""
        assert index == self.applied_index + 1, (index, self.applied_index)
        self.applied_index = index

    def _execute(self, cmd: dict[str, Any]) -> Result:
        op, k = cmd["op"], cmd["k"]
        if op == "put":
            self.data[k] = cmd["v"]
            return {"ok": True}
        if op == "delete":
            existed = self.data.pop(k, None) is not None
            return {"ok": True, "existed": existed}
        if op == "cas":
            cur = self.data.get(k)
            if cur == cmd.get("exp"):
                if cmd["v"] is None:
                    self.data.pop(k, None)
                else:
                    self.data[k] = cmd["v"]
                return {"ok": True, "swapped": True}
            return {"ok": True, "swapped": False, "cur": cur}
        return {"error": f"unknown op {op!r}"}

    def get(self, key: str) -> str | None:
        return self.data.get(key)

    def cached_result(self, cid: str, seq: int) -> Result | None:
        sess = self.sessions.get(cid)
        if self.dedup and sess is not None and sess[0] == seq:
            return sess[1]  # type: ignore[no-any-return]
        return None

    # snapshots ---------------------------------------------------------------
    def snapshot(self) -> dict[str, Any]:
        return {
            "data": dict(self.data),
            "sessions": {c: [s[0], dict(s[1])] for c, s in self.sessions.items()},
        }

    def restore(self, index: int, snap: dict[str, Any] | None) -> None:
        snap = snap or {"data": {}, "sessions": {}}
        self.data = dict(snap["data"])
        self.sessions = {c: [s[0], dict(s[1])] for c, s in snap["sessions"].items()}
        self.applied_index = index
