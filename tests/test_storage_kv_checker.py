from __future__ import annotations

import json
import math
import os
from pathlib import Path

from raftkv.check import linearizability as lin
from raftkv.kv.state_machine import KVStateMachine
from raftkv.raft import codec
from raftkv.raft.messages import (
    AppendEntries,
    AppendLog,
    Entry,
    EntryKind,
    InstallSnapshot,
    SaveSnapshot,
    SetHardState,
    Snapshot,
    TruncateLog,
)
from raftkv.raft.storage import FileStorage, MemoryStorage


def E(i: int, t: int, d: object = None) -> Entry:
    return Entry(i, t, EntryKind.COMMAND, d)


# ------------------------------------------------------------------ storage


def test_file_storage_roundtrip_and_truncate(tmp_path: Path) -> None:
    s = FileStorage(str(tmp_path))
    s.bootstrap([1, 2, 3])
    s.load()
    s.write([SetHardState(3, 2), AppendLog((E(1, 1, "a"), E(2, 1, "b"), E(3, 2, "c")))])
    s.write([TruncateLog(3), AppendLog((E(3, 3, "C"),))])
    s.sync()
    s.close()
    st = FileStorage(str(tmp_path)).load()
    assert (st.term, st.voted_for) == (3, 2)
    assert [(e.index, e.term, e.data) for e in st.entries] == [
        (1, 1, "a"),
        (2, 1, "b"),
        (3, 3, "C"),
    ]
    assert st.snapshot.voters == (1, 2, 3)


def test_file_storage_survives_torn_tail(tmp_path: Path) -> None:
    s = FileStorage(str(tmp_path))
    s.bootstrap([1])
    s.load()
    s.write([AppendLog((E(1, 1, "a"),))])
    s.write([AppendLog((E(2, 1, "b"),))])
    s.sync()
    s.close()
    wal = tmp_path / "wal.log"
    data = wal.read_bytes()
    wal.write_bytes(data[:-3])  # crash in the middle of the last record
    st = FileStorage(str(tmp_path)).load()
    assert [e.data for e in st.entries] == ["a"]
    # and the WAL is usable again afterwards
    s2 = FileStorage(str(tmp_path))
    s2.load()
    s2.write([AppendLog((E(2, 1, "b2"),))])
    s2.sync()
    s2.close()
    assert [e.data for e in FileStorage(str(tmp_path)).load().entries] == ["a", "b2"]


def test_file_storage_snapshot_compaction(tmp_path: Path) -> None:
    s = FileStorage(str(tmp_path))
    s.bootstrap([1, 2])
    s.load()
    s.write([AppendLog(tuple(E(i, 1, i) for i in range(1, 11)))])
    s.write([SaveSnapshot(Snapshot(7, 1, (1, 2), {"x": 1}), None)])
    s.write([AppendLog((E(11, 2, 11),))])
    s.sync()
    s.close()
    st = FileStorage(str(tmp_path)).load()
    assert st.snapshot.index == 7 and st.snapshot.data == {"x": 1}
    assert [e.index for e in st.entries] == [8, 9, 10, 11]
    assert sorted(os.listdir(tmp_path)) == ["snapshot-7.json", "wal.log"]


def test_file_storage_crash_during_snapshot_keeps_old_pair(tmp_path: Path) -> None:
    s = FileStorage(str(tmp_path))
    s.bootstrap([1])
    s.load()
    s.write([AppendLog((E(1, 1, "a"), E(2, 1, "b")))])
    s.sync()
    s.close()
    # a crash after writing the new snapshot file but before the WAL rename
    (tmp_path / "snapshot-2.json").write_text(
        json.dumps(codec.snapshot_to_obj(Snapshot(2, 1, (1,), {"k": "v"})))
    )
    (tmp_path / "wal.log.tmp").write_bytes(b"garbage")
    st = FileStorage(str(tmp_path)).load()
    assert st.snapshot.index == 0 and [e.data for e in st.entries] == ["a", "b"]


def test_memory_storage_power_loss_drops_unsynced() -> None:
    m = MemoryStorage([1])
    m.write([SetHardState(1, 1)])
    m.sync()
    m.write([SetHardState(2, 1)])
    m.crash(lose_unsynced=True)
    assert m.load().term == 1
    m.write([SetHardState(3, 1)])
    m.crash(lose_unsynced=False)
    assert m.load().term == 3


def test_codec_roundtrip() -> None:
    msgs = [
        AppendEntries(
            1, 2, 5, 3, 4, (E(4, 5, {"op": "put"}), Entry(5, 5, EntryKind.CONFIG, (1, 2, 3))), 3, 9
        ),
        InstallSnapshot(1, 2, 5, Snapshot(10, 4, (1, 2, 3), {"data": {}, "sessions": {}}), 2),
    ]
    for m in msgs:
        assert codec.decode(json.loads(json.dumps(codec.encode(m)))) == m


# ----------------------------------------------------------------------- kv


def test_kv_exactly_once_and_snapshot_keeps_sessions() -> None:
    kv = KVStateMachine()
    cas = {"op": "cas", "k": "x", "exp": None, "v": "1", "cid": "c", "seq": 1}
    assert kv.apply(1, cas) == {"ok": True, "swapped": True}
    # the same request retried (e.g. after a timeout) is not re-executed
    assert kv.apply(2, cas) == {"ok": True, "swapped": True}
    assert kv.get("x") == "1"
    # dedup state survives a snapshot/restore cycle
    kv2 = KVStateMachine()
    kv2.restore(2, kv.snapshot())
    assert kv2.apply(3, cas) == {"ok": True, "swapped": True}
    assert kv2.apply(4, {**cas, "seq": 0}) == {"error": "stale_request"}


def test_kv_without_dedup_double_applies() -> None:
    kv = KVStateMachine(dedup=False)
    cas = {"op": "cas", "k": "x", "exp": None, "v": "1", "cid": "c", "seq": 1}
    kv.apply(1, cas)
    assert kv.apply(2, cas) == {"ok": True, "swapped": False, "cur": "1"}


# ------------------------------------------------------------------ checker


def op(kind: str, call: float, ret: float, out: object, **kw: object) -> lin.Op:
    return lin.Op("c", kind, "k", call=call, ret=ret, output=out, **kw)  # type: ignore[arg-type]


def test_checker_accepts_concurrent_overlap() -> None:
    h = [
        op("put", 0, 10, True, value="a"),
        op("get", 1, 2, "a"),  # overlaps the put: may see it
        op("get", 3, 4, None),  # ... and this one may not: put linearized after?
    ]
    # get=a then get=None is impossible (no delete) -> not linearizable
    assert not lin.check(h).ok
    h[2] = op("get", 3, 4, "a")
    assert lin.check(h).ok


def test_checker_rejects_stale_read() -> None:
    h = [op("put", 0, 1, True, value="a"), op("put", 2, 3, True, value="b"), op("get", 4, 5, "a")]
    r = lin.check(h)
    assert not r.ok and "NOT LINEARIZABLE" in r.report()


def test_checker_unknown_write_may_or_may_not_apply() -> None:
    h = [
        op("put", 0, math.inf, lin.UNKNOWN, value="a"),
        op("get", 5, 6, None),
        op("get", 7, 8, "a"),
    ]
    assert lin.check(h).ok  # put took effect between the two gets
    h.append(op("get", 9, 10, None))
    assert not lin.check(h).ok  # ... but it cannot un-happen


def test_checker_cas_semantics() -> None:
    h = [
        op("put", 0, 1, True, value="a"),
        op("cas", 2, 3, True, expected="a", value="b"),
        op("cas", 4, 5, True, expected="a", value="c"),
    ]  # second swap impossible
    assert not lin.check(h).ok


def test_checker_partitions_by_key() -> None:
    h = [
        lin.Op("c", "put", "x", "1", call=0, ret=1, output=True),
        lin.Op("c", "get", "y", call=2, ret=3, output=None),
    ]
    r = lin.check(h)
    assert r.ok and r.keys_checked == 2
