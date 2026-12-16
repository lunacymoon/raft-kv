"""Durable storage for Raft's persistent state.

Two implementations share one contract:

* ``write(ops)`` makes ops visible to a later ``load`` *if the process dies*
  but not necessarily if the machine loses power (think: page cache).
* ``sync()`` makes every previously written op survive power loss (fsync).

``MemoryStorage`` models exactly that split so the simulator can crash nodes
with or without losing unsynced writes. ``FileStorage`` is a CRC-protected
write-ahead log plus snapshot files, used by the real server.
"""

from __future__ import annotations

import json
import os
import struct
import zlib
from collections.abc import Iterable
from typing import Any

from . import codec
from .messages import (
    AppendLog,
    Entry,
    NodeId,
    SaveSnapshot,
    SetHardState,
    Snapshot,
    StorageOp,
    TruncateLog,
)
from .node import PersistentState


class LogState:
    """In-memory image of persistent state that storage ops are applied to."""

    def __init__(self, voters: Iterable[NodeId] = ()) -> None:
        self.term = 0
        self.voted_for: NodeId | None = None
        self.snapshot = Snapshot(0, 0, tuple(sorted(voters)), None)
        self.entries: list[Entry] = []

    def apply(self, op: StorageOp) -> None:
        if isinstance(op, SetHardState):
            self.term, self.voted_for = op.term, op.voted_for
        elif isinstance(op, AppendLog):
            if op.entries:
                expect = self.snapshot.index + len(self.entries) + 1
                assert op.entries[0].index == expect, (op.entries[0].index, expect)
                self.entries.extend(op.entries)
        elif isinstance(op, TruncateLog):
            keep = op.from_index - self.snapshot.index - 1
            del self.entries[max(keep, 0) :]
        elif isinstance(op, SaveSnapshot):
            s = op.snapshot
            if op.keep_entries is None:
                self.entries = [e for e in self.entries if e.index > s.index]
            else:
                self.entries = list(op.keep_entries)
            self.snapshot = s
        else:  # pragma: no cover
            raise TypeError(op)

    def state(self) -> PersistentState:
        return PersistentState(self.term, self.voted_for, self.snapshot, tuple(self.entries))

    def copy(self) -> LogState:
        c = LogState()
        c.term, c.voted_for, c.snapshot = self.term, self.voted_for, self.snapshot
        c.entries = list(self.entries)
        return c


class MemoryStorage:
    """Simulated disk: ``durable`` survives power loss, ``pending`` does not."""

    def __init__(self, voters: Iterable[NodeId] = ()) -> None:
        self.durable = LogState(voters)
        self.pending: list[StorageOp] = []
        self.writes = 0
        self.syncs = 0

    def load(self) -> PersistentState:
        assert not self.pending, "load with unsynced writes; call crash() first"
        return self.durable.copy().state()

    def write(self, ops: list[StorageOp]) -> None:
        self.pending.extend(ops)
        self.writes += 1

    def sync(self) -> None:
        for op in self.pending:
            self.durable.apply(op)
        self.pending = []
        self.syncs += 1

    def crash(self, lose_unsynced: bool) -> None:
        if lose_unsynced:
            self.pending = []
        else:
            self.sync()


# --------------------------------------------------------------------------
# File storage

_HDR = struct.Struct(">II")  # length, crc32


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class FileStorage:
    """WAL + snapshot files.

    Layout::

        dir/wal.log              records: len | crc32 | json
        dir/snapshot-<idx>.json  state machine image (referenced from the WAL)

    The first WAL record names the snapshot the log continues from, so taking a
    snapshot is: write new snapshot file -> fsync -> write a fresh WAL that
    references it -> fsync -> atomic rename -> fsync dir. A crash at any point
    leaves either the old or the new (snapshot, WAL) pair, never a mix.
    """

    def __init__(self, path: str, fsync: bool = True) -> None:
        self.path = path
        self.do_fsync = fsync
        os.makedirs(path, exist_ok=True)
        self.state = LogState()
        self._wal = os.path.join(path, "wal.log")
        self._fh: Any = None
        self._dirty = False
        self.fsyncs = 0

    # -- helpers
    def _snap_file(self, index: int) -> str:
        return os.path.join(self.path, f"snapshot-{index}.json")

    @staticmethod
    def _record(obj: Any) -> bytes:
        body = json.dumps(obj, separators=(",", ":")).encode()
        return _HDR.pack(len(body), zlib.crc32(body)) + body

    def _fsync(self, fd: int) -> None:
        if self.do_fsync:
            os.fsync(fd)
            self.fsyncs += 1

    # -- API
    def exists(self) -> bool:
        return os.path.exists(self._wal)

    def bootstrap(self, voters: Iterable[NodeId]) -> None:
        self.state = LogState(voters)
        self._rewrite()

    def load(self) -> PersistentState:
        st = LogState()
        with open(self._wal, "rb") as f:
            raw = f.read()
        pos, good = 0, 0
        first = True
        while pos + _HDR.size <= len(raw):
            n, crc = _HDR.unpack_from(raw, pos)
            body = raw[pos + _HDR.size : pos + _HDR.size + n]
            if len(body) < n or zlib.crc32(body) != crc:
                break  # torn tail from a crash mid-write
            rec = json.loads(body)
            if first:
                with open(self._snap_file(rec["snap"])) as sf:
                    st.snapshot = codec.snapshot_from_obj(json.load(sf))
                first = False
            elif "h" in rec:
                st.term, st.voted_for = rec["h"]
            elif "a" in rec:
                st.apply(AppendLog(tuple(codec.entry_from_obj(e) for e in rec["a"])))
            elif "x" in rec:
                st.apply(TruncateLog(rec["x"]))
            pos += _HDR.size + n
            good = pos
        if good < len(raw):
            with open(self._wal, "r+b") as f:
                f.truncate(good)
                self._fsync(f.fileno())
        self.state = st
        self._fh = open(self._wal, "ab")
        return st.state()

    def write(self, ops: list[StorageOp]) -> None:
        buf = bytearray()
        for op in ops:
            if isinstance(op, SaveSnapshot):
                if buf:
                    self._fh.write(buf)
                    buf = bytearray()
                self.state.apply(op)
                self._rewrite()
                continue
            self.state.apply(op)
            if isinstance(op, SetHardState):
                buf += self._record({"h": [op.term, op.voted_for]})
            elif isinstance(op, AppendLog):
                buf += self._record({"a": [codec.entry_to_obj(e) for e in op.entries]})
            elif isinstance(op, TruncateLog):
                buf += self._record({"x": op.from_index})
        if buf:
            self._fh.write(buf)
            self._dirty = True

    def sync(self) -> None:
        if self._dirty:
            self._fh.flush()
            self._fsync(self._fh.fileno())
            self._dirty = False

    def close(self) -> None:
        if self._fh:
            self._fh.close()
            self._fh = None

    def _rewrite(self) -> None:
        st = self.state
        snap_path = self._snap_file(st.snapshot.index)
        tmp = snap_path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(codec.snapshot_to_obj(st.snapshot), f)
            f.flush()
            self._fsync(f.fileno())
        os.replace(tmp, snap_path)
        wal_tmp = self._wal + ".tmp"
        with open(wal_tmp, "wb") as f:
            f.write(self._record({"snap": st.snapshot.index}))
            f.write(self._record({"h": [st.term, st.voted_for]}))
            if st.entries:
                f.write(self._record({"a": [codec.entry_to_obj(e) for e in st.entries]}))
            f.flush()
            self._fsync(f.fileno())
        if self._fh:
            self._fh.flush()
            self._fh.close()
        os.replace(wal_tmp, self._wal)
        if self.do_fsync:
            _fsync_dir(self.path)
        self._fh = open(self._wal, "ab")
        self._dirty = False
        for name in os.listdir(self.path):
            if (
                name.startswith("snapshot-")
                and name.endswith(".json")
                and name != os.path.basename(snap_path)
            ):
                os.remove(os.path.join(self.path, name))
