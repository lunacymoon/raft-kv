"""JSON-compatible encoding of Raft messages, entries and snapshots.

Used by the TCP transport, the on-disk WAL and (optionally) by the simulator,
so that serialization bugs show up in deterministic tests too.
"""

from __future__ import annotations

from typing import Any

from .messages import (
    AppendEntries,
    AppendEntriesResp,
    Entry,
    EntryKind,
    InstallSnapshot,
    InstallSnapshotResp,
    Message,
    RequestVote,
    RequestVoteResp,
    Snapshot,
)


def entry_to_obj(e: Entry) -> list[Any]:
    data = list(e.data) if e.kind is EntryKind.CONFIG else e.data
    return [e.index, e.term, e.kind.value, data]


def entry_from_obj(o: list[Any]) -> Entry:
    kind = EntryKind(o[2])
    data = tuple(o[3]) if kind is EntryKind.CONFIG else o[3]
    return Entry(o[0], o[1], kind, data)


def snapshot_to_obj(s: Snapshot) -> dict[str, Any]:
    return {"index": s.index, "term": s.term, "voters": list(s.voters), "data": s.data}


def snapshot_from_obj(o: dict[str, Any]) -> Snapshot:
    return Snapshot(o["index"], o["term"], tuple(o["voters"]), o["data"])


def encode(m: Message) -> dict[str, Any]:
    if isinstance(m, AppendEntries):
        return {
            "t": "ae",
            "s": m.src,
            "d": m.dst,
            "term": m.term,
            "pi": m.prev_index,
            "pt": m.prev_term,
            "e": [entry_to_obj(e) for e in m.entries],
            "c": m.commit,
            "r": m.read_ctx,
        }
    if isinstance(m, AppendEntriesResp):
        return {
            "t": "aer",
            "s": m.src,
            "d": m.dst,
            "term": m.term,
            "ok": m.success,
            "m": m.match_index,
            "h": m.hint_index,
            "r": m.read_ctx,
        }
    if isinstance(m, RequestVote):
        return {
            "t": "rv",
            "s": m.src,
            "d": m.dst,
            "term": m.term,
            "li": m.last_log_index,
            "lt": m.last_log_term,
            "pv": m.pre_vote,
        }
    if isinstance(m, RequestVoteResp):
        return {
            "t": "rvr",
            "s": m.src,
            "d": m.dst,
            "term": m.term,
            "g": m.granted,
            "pv": m.pre_vote,
        }
    if isinstance(m, InstallSnapshot):
        return {
            "t": "is",
            "s": m.src,
            "d": m.dst,
            "term": m.term,
            "snap": snapshot_to_obj(m.snapshot),
            "r": m.read_ctx,
        }
    if isinstance(m, InstallSnapshotResp):
        return {
            "t": "isr",
            "s": m.src,
            "d": m.dst,
            "term": m.term,
            "m": m.match_index,
            "r": m.read_ctx,
        }
    raise TypeError(f"unknown message {m!r}")


def decode(o: dict[str, Any]) -> Message:
    t = o["t"]
    if t == "ae":
        return AppendEntries(
            o["s"],
            o["d"],
            o["term"],
            o["pi"],
            o["pt"],
            tuple(entry_from_obj(e) for e in o["e"]),
            o["c"],
            o["r"],
        )
    if t == "aer":
        return AppendEntriesResp(o["s"], o["d"], o["term"], o["ok"], o["m"], o["h"], o["r"])
    if t == "rv":
        return RequestVote(o["s"], o["d"], o["term"], o["li"], o["lt"], o["pv"])
    if t == "rvr":
        return RequestVoteResp(o["s"], o["d"], o["term"], o["g"], o["pv"])
    if t == "is":
        return InstallSnapshot(o["s"], o["d"], o["term"], snapshot_from_obj(o["snap"]), o["r"])
    if t == "isr":
        return InstallSnapshotResp(o["s"], o["d"], o["term"], o["m"], o["r"])
    raise ValueError(f"unknown message type {t!r}")
