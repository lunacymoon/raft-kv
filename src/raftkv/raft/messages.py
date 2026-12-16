"""Raft wire types.

Everything here is a plain immutable value. The same objects are used by the
deterministic simulator and by the real TCP transport (via :mod:`codec`).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

NodeId = int


class EntryKind(StrEnum):
    NOOP = "noop"  # appended by every new leader (needed for commit + ReadIndex)
    COMMAND = "cmd"  # opaque state-machine command
    CONFIG = "config"  # new voter set (single-server membership change)


@dataclass(frozen=True, slots=True)
class Entry:
    index: int
    term: int
    kind: EntryKind
    data: Any = None


@dataclass(frozen=True, slots=True)
class Snapshot:
    """State-machine image covering every entry up to and including ``index``."""

    index: int
    term: int
    voters: tuple[NodeId, ...]
    data: Any


@dataclass(frozen=True, slots=True)
class RequestVote:
    src: NodeId
    dst: NodeId
    term: int
    last_log_index: int
    last_log_term: int
    pre_vote: bool = False


@dataclass(frozen=True, slots=True)
class RequestVoteResp:
    src: NodeId
    dst: NodeId
    term: int
    granted: bool
    pre_vote: bool = False


@dataclass(frozen=True, slots=True)
class AppendEntries:
    src: NodeId
    dst: NodeId
    term: int
    prev_index: int
    prev_term: int
    entries: tuple[Entry, ...]
    commit: int
    # Leader-side heartbeat sequence number, echoed back so that ReadIndex can
    # tell which acknowledgements were sent *after* a read was registered.
    read_ctx: int = 0


@dataclass(frozen=True, slots=True)
class AppendEntriesResp:
    src: NodeId
    dst: NodeId
    term: int
    success: bool
    match_index: int  # valid when success
    hint_index: int = 0  # where the leader should retry from when not success
    read_ctx: int = 0


@dataclass(frozen=True, slots=True)
class InstallSnapshot:
    src: NodeId
    dst: NodeId
    term: int
    snapshot: Snapshot
    read_ctx: int = 0


@dataclass(frozen=True, slots=True)
class InstallSnapshotResp:
    src: NodeId
    dst: NodeId
    term: int
    match_index: int
    read_ctx: int = 0


Message = (
    RequestVote
    | RequestVoteResp
    | AppendEntries
    | AppendEntriesResp
    | InstallSnapshot
    | InstallSnapshotResp
)


# --- storage operations ----------------------------------------------------
# The core never touches a disk. It emits an ordered list of these ops; the
# driver must make them durable (fsync) *before* releasing any message or
# applying any entry produced by the same step. See docs/design.md, "I/O
# contract".


@dataclass(frozen=True, slots=True)
class SetHardState:
    term: int
    voted_for: NodeId | None


@dataclass(frozen=True, slots=True)
class AppendLog:
    entries: tuple[Entry, ...]


@dataclass(frozen=True, slots=True)
class TruncateLog:
    from_index: int  # delete every entry with index >= from_index


@dataclass(frozen=True, slots=True)
class SaveSnapshot:
    snapshot: Snapshot
    # Entries with index > snapshot.index that survive. ``None`` means "keep
    # whatever the log has after snapshot.index" (local compaction); a tuple
    # means "replace the log with exactly these" (InstallSnapshot).
    keep_entries: tuple[Entry, ...] | None = None


StorageOp = SetHardState | AppendLog | TruncateLog | SaveSnapshot


@dataclass(frozen=True, slots=True)
class ReadState:
    """A ReadIndex request is safe to serve once the local applied index >= index."""

    read_id: Any
    index: int


@dataclass(slots=True)
class Ready:
    """Everything one or more steps produced; consumed by the driver in order:

    1. persist ``storage_ops`` (and fsync),
    2. send ``messages``,
    3. restore ``restore`` (if any) then apply ``committed``,
    4. serve ``read_states`` once applied far enough,
    5. fail ``dropped_reads``/``dropped_proposals`` back to clients.
    """

    storage_ops: list[StorageOp] = field(default_factory=list)
    messages: list[Message] = field(default_factory=list)
    restore: Snapshot | None = None
    committed: list[Entry] = field(default_factory=list)
    read_states: list[ReadState] = field(default_factory=list)
    dropped_reads: list[Any] = field(default_factory=list)
    became_leader: bool = False
    lost_leadership: bool = False

    def empty(self) -> bool:
        return not (
            self.storage_ops
            or self.messages
            or self.restore
            or self.committed
            or self.read_states
            or self.dropped_reads
            or self.became_leader
            or self.lost_leadership
        )
