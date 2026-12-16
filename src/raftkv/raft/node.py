"""The Raft consensus core as a pure, deterministic state machine.

``RaftNode`` never reads a clock, never opens a socket and never touches a
disk. Its only inputs are method calls (``tick``, ``step``, ``propose``,
``read_index`` ...) and its only output is the :class:`Ready` returned by
``take_ready``. Randomness (election timeouts) comes from an injected
``random.Random``. This is what lets the exact same code run inside the
deterministic simulator and behind real TCP + fsync.

Invariant markers of the form ``[INV-x]`` refer to the table in
``docs/design.md``.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from .messages import (
    AppendEntries,
    AppendEntriesResp,
    AppendLog,
    Entry,
    EntryKind,
    InstallSnapshot,
    InstallSnapshotResp,
    Message,
    NodeId,
    ReadState,
    Ready,
    RequestVote,
    RequestVoteResp,
    SaveSnapshot,
    SetHardState,
    Snapshot,
    TruncateLog,
)


class Role(StrEnum):
    FOLLOWER = "follower"
    PRE_CANDIDATE = "pre-candidate"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass(frozen=True)
class RaftConfig:
    election_timeout_min: int = 15  # ticks
    election_timeout_max: int = 30  # ticks (exclusive)
    heartbeat_ticks: int = 3
    max_entries_per_append: int = 256
    snapshot_resend_heartbeats: int = 10
    pre_vote: bool = True
    check_quorum: bool = True
    # --- deliberately broken variants (for proving the test harness works) ---
    # Commit entries from previous terms by counting replicas (Raft paper
    # Figure 8). Never enable outside tests.
    unsafe_commit_previous_term: bool = False
    # Grant votes without the "candidate's log is at least as up-to-date" check.
    unsafe_skip_log_check: bool = False
    # Do not persist votedFor (a restarted node may vote twice in one term).
    unsafe_forget_vote: bool = False


@dataclass(frozen=True)
class PersistentState:
    term: int
    voted_for: NodeId | None
    snapshot: Snapshot
    entries: tuple[Entry, ...]


class NotLeader(Exception):
    pass


@dataclass
class _Progress:
    match: int = 0
    next: int = 1
    probing: bool = True  # probe: one append in flight; replicate: pipelined
    paused: bool = False  # probe state: waiting for a response
    snapshot_inflight: bool = False
    snapshot_heartbeats: int = 0
    match_at_last_heartbeat: int = 0
    recent_active: bool = False


@dataclass
class _ReadBatch:
    ctx: int
    reads: list[tuple[Any, int]]
    acks: set[NodeId] = field(default_factory=set)


class RaftNode:
    def __init__(
        self,
        node_id: NodeId,
        config: RaftConfig,
        rng: random.Random,
        state: PersistentState,
    ) -> None:
        self.id = node_id
        self.cfg = config
        self.rng = rng

        # persistent state (mirrored to storage through Ready.storage_ops)
        self.term = state.term
        self.voted_for = state.voted_for
        self.snap = state.snapshot
        self.log: list[Entry] = list(state.entries)

        # volatile state
        self.commit_index = self.snap.index
        self.applied = self.snap.index  # last index handed to the driver
        self.role = Role.FOLLOWER
        self.leader_id: NodeId | None = None
        self.voters: tuple[NodeId, ...] = ()
        self._config_index = 0
        self._recompute_config()

        self._election_elapsed = 0
        self._leader_contact_elapsed = 1 << 30
        self._heartbeat_elapsed = 0
        self._randomized_timeout = 0
        self._reset_election_timer()
        self._votes: set[NodeId] = set()
        self._progress: dict[NodeId, _Progress] = {}

        # ReadIndex machinery (leader only)
        self._read_seq = 0
        self._reads_waiting_commit: list[Any] = []
        self._unsent_reads: list[tuple[Any, int]] = []
        self._read_batches: list[_ReadBatch] = []

        self._need_broadcast = False
        self._ready = Ready()

    # ------------------------------------------------------------------ log
    @property
    def last_index(self) -> int:
        return self.snap.index + len(self.log)

    @property
    def last_term(self) -> int:
        return self.log[-1].term if self.log else self.snap.term

    def term_at(self, index: int) -> int | None:
        if index == self.snap.index:
            return self.snap.term
        if index < self.snap.index or index > self.last_index:
            return None
        return self.log[index - self.snap.index - 1].term

    def entry_at(self, index: int) -> Entry:
        return self.log[index - self.snap.index - 1]

    def _entries(self, lo: int, hi: int) -> list[Entry]:
        """Entries with lo <= index <= hi (both must be > snap.index)."""
        base = self.snap.index + 1
        return self.log[lo - base : hi - base + 1]

    def _append(self, entries: list[Entry]) -> None:
        if not entries:
            return
        assert entries[0].index == self.last_index + 1, "log gap"
        self.log.extend(entries)
        self._ready.storage_ops.append(AppendLog(tuple(entries)))
        for e in entries:
            if e.kind is EntryKind.CONFIG:
                self._set_config(tuple(e.data), e.index)

    def _truncate(self, from_index: int) -> None:
        # [INV-COMMITTED-NEVER-TRUNCATED]
        assert from_index > self.commit_index, (
            f"node {self.id} would truncate committed entry {from_index} "
            f"(commit={self.commit_index})"
        )
        del self.log[from_index - self.snap.index - 1 :]
        self._ready.storage_ops.append(TruncateLog(from_index))
        if self._config_index >= from_index:
            self._recompute_config()

    # --------------------------------------------------------------- config
    def _recompute_config(self) -> None:
        for e in reversed(self.log):
            if e.kind is EntryKind.CONFIG:
                self._set_config(tuple(e.data), e.index)
                return
        self._set_config(tuple(self.snap.voters), self.snap.index)

    def _set_config(self, voters: tuple[NodeId, ...], index: int) -> None:
        self.voters = tuple(sorted(voters))
        self._config_index = index
        if self.role is Role.LEADER:
            for v in self.voters:
                if v != self.id and v not in self._progress:
                    self._progress[v] = _Progress(next=self.last_index + 1)
            for p in list(self._progress):
                if p not in self.voters:
                    del self._progress[p]

    def _config_at(self, index: int) -> tuple[NodeId, ...]:
        for e in reversed(self._entries(self.snap.index + 1, index)):
            if e.kind is EntryKind.CONFIG:
                return tuple(e.data)
        return tuple(self.snap.voters)

    def _quorum(self) -> int:
        return len(self.voters) // 2 + 1

    # --------------------------------------------------------------- timers
    def _reset_election_timer(self) -> None:
        self._election_elapsed = 0
        span = self.cfg.election_timeout_max - self.cfg.election_timeout_min
        self._randomized_timeout = self.cfg.election_timeout_min + self.rng.randrange(span)

    def _in_lease(self) -> bool:
        """True while we believe a leader is alive (used to ignore disruptive
        RequestVotes, Raft thesis section 4.2.3)."""
        return (
            self.cfg.check_quorum
            and self.leader_id is not None
            and self._leader_contact_elapsed < self.cfg.election_timeout_min
        )

    def tick(self) -> None:
        self._leader_contact_elapsed += 1
        if self.role is Role.LEADER:
            self._leader_contact_elapsed = 0
            self._election_elapsed += 1
            self._heartbeat_elapsed += 1
            if self._election_elapsed >= self.cfg.election_timeout_min:
                self._election_elapsed = 0
                if self.cfg.check_quorum:
                    active = sum(
                        1 for v in self.voters if v == self.id or self._progress[v].recent_active
                    )
                    for pr in self._progress.values():
                        pr.recent_active = False
                    if active < self._quorum():
                        self._become_follower(self.term, None)
                        return
            if self._heartbeat_elapsed >= self.cfg.heartbeat_ticks:
                self._heartbeat_elapsed = 0
                self._broadcast_heartbeat()
            return
        self._election_elapsed += 1
        if self._election_elapsed >= self._randomized_timeout:
            self._reset_election_timer()
            if self.id in self.voters:
                self._campaign()

    # ---------------------------------------------------------- transitions
    def _set_hard_state(self, term: int, voted_for: NodeId | None) -> None:
        self.term = term
        self.voted_for = voted_for
        persisted_vote = None if self.cfg.unsafe_forget_vote else voted_for
        self._ready.storage_ops.append(SetHardState(term, persisted_vote))

    def _become_follower(self, term: int, leader: NodeId | None) -> None:
        was_leader = self.role is Role.LEADER
        if term > self.term:
            self._set_hard_state(term, None)
        self.role = Role.FOLLOWER
        self.leader_id = leader
        self._progress = {}
        self._votes = set()
        self._reset_election_timer()
        if was_leader:
            self._ready.lost_leadership = True
            self._drop_reads()

    def _campaign(self) -> None:
        if self.cfg.pre_vote:
            self.role = Role.PRE_CANDIDATE
            self.leader_id = None
            self._votes = {self.id}
            if len(self._votes) >= self._quorum():
                self._become_candidate()
                return
            self._send_vote_requests(self.term + 1, pre_vote=True)
        else:
            self._become_candidate()

    def _become_candidate(self) -> None:
        self._set_hard_state(self.term + 1, self.id)  # [INV-ONE-VOTE-PER-TERM]
        self.role = Role.CANDIDATE
        self.leader_id = None
        self._votes = {self.id}
        self._reset_election_timer()
        if len(self._votes) >= self._quorum():
            self._become_leader()
            return
        self._send_vote_requests(self.term, pre_vote=False)

    def _send_vote_requests(self, term: int, pre_vote: bool) -> None:
        for v in self.voters:
            if v != self.id:
                self._send(RequestVote(self.id, v, term, self.last_index, self.last_term, pre_vote))

    def _become_leader(self) -> None:
        self.role = Role.LEADER
        self.leader_id = self.id
        self._heartbeat_elapsed = 0
        self._election_elapsed = 0
        self._progress = {
            v: _Progress(next=self.last_index + 1, match=0) for v in self.voters if v != self.id
        }
        self._ready.became_leader = True
        # A no-op in the new term lets the leader commit (and so learn the
        # commit index of) everything from previous terms. [INV-LEADER-NOOP]
        self._append([Entry(self.last_index + 1, self.term, EntryKind.NOOP)])
        self._maybe_commit()
        self._broadcast_append()

    # ------------------------------------------------------------- proposals
    def propose(self, data: Any) -> int:
        """Append a command; returns its index. Raises NotLeader."""
        if self.role is not Role.LEADER:
            raise NotLeader(self.leader_id)
        idx = self.last_index + 1
        self._append([Entry(idx, self.term, EntryKind.COMMAND, data)])
        self._need_broadcast = True
        self._maybe_commit()
        return idx

    def propose_config(self, voters: tuple[NodeId, ...]) -> int:
        """Single-server membership change (Raft thesis ch. 4)."""
        if self.role is not Role.LEADER:
            raise NotLeader(self.leader_id)
        new, old = set(voters), set(self.voters)
        if len(new ^ old) != 1:
            raise ValueError("only single-server changes are supported")
        # Ongaro's fix: a leader must commit an entry in its own term before
        # changing membership, otherwise two configs can each form a quorum.
        if self.term_at(self.commit_index) != self.term:
            raise ValueError("leader has not committed an entry in its term yet")
        if self._config_index > self.commit_index:
            raise ValueError("a membership change is already in progress")
        idx = self.last_index + 1
        self._append([Entry(idx, self.term, EntryKind.CONFIG, tuple(sorted(new)))])
        self._need_broadcast = True
        self._maybe_commit()
        return idx

    def read_index(self, read_id: Any) -> None:
        """Start a linearizable read. A ReadState for ``read_id`` appears in a
        later Ready, or the id shows up in ``dropped_reads``."""
        if self.role is not Role.LEADER:
            raise NotLeader(self.leader_id)
        if self.term_at(self.commit_index) != self.term:
            # [INV-READINDEX-CURRENT-TERM] commit index from a previous term may
            # be stale; wait until our no-op commits.
            self._reads_waiting_commit.append(read_id)
            return
        self._register_read(read_id)

    def _register_read(self, read_id: Any) -> None:
        if self._quorum() == 1 and self.id in self.voters:
            self._ready.read_states.append(ReadState(read_id, self.commit_index))
        else:
            self._unsent_reads.append((read_id, self.commit_index))

    def _drop_reads(self) -> None:
        dropped = list(self._reads_waiting_commit)
        dropped += [r for r, _ in self._unsent_reads]
        for b in self._read_batches:
            dropped += [r for r, _ in b.reads]
        self._reads_waiting_commit = []
        self._unsent_reads = []
        self._read_batches = []
        self._ready.dropped_reads.extend(dropped)

    def _read_ack(self, src: NodeId, ctx: int) -> None:
        if ctx == 0 or not self._read_batches:
            return
        for b in self._read_batches:
            if b.ctx <= ctx and src in self.voters:
                b.acks.add(src)
        q = self._quorum()
        while self._read_batches and len(self._read_batches[0].acks) >= q:
            b = self._read_batches.pop(0)
            self._ready.read_states.extend(ReadState(r, i) for r, i in b.reads)

    # ------------------------------------------------------------ compaction
    def compact(self, index: int, data: Any) -> None:
        """Replace the log prefix up to ``index`` with a snapshot. The caller
        guarantees ``data`` is the state machine after applying ``index``."""
        if index <= self.snap.index:
            return
        assert index <= self.applied, "cannot snapshot unapplied entries"
        term = self.term_at(index)
        assert term is not None
        snap = Snapshot(index, term, self._config_at(index), data)
        self.log = self.log[index - self.snap.index :]
        self.snap = snap
        self._ready.storage_ops.append(SaveSnapshot(snap, None))

    # ---------------------------------------------------------- replication
    def _send(self, m: Message) -> None:
        self._ready.messages.append(m)

    def _send_append(self, peer: NodeId, heartbeat: bool = False) -> None:
        pr = self._progress[peer]
        if pr.next <= self.snap.index:
            if pr.snapshot_inflight and not heartbeat:
                return
            if pr.snapshot_inflight:
                pr.snapshot_heartbeats += 1
                if pr.snapshot_heartbeats < self.cfg.snapshot_resend_heartbeats:
                    return
            pr.snapshot_inflight = True
            pr.snapshot_heartbeats = 0
            self._send(InstallSnapshot(self.id, peer, self.term, self.snap, self._read_seq))
            return
        if pr.probing and pr.paused and not heartbeat:
            return
        prev = pr.next - 1
        prev_term = self.term_at(prev)
        assert prev_term is not None
        hi = min(self.last_index, pr.next + self.cfg.max_entries_per_append - 1)
        ents = tuple(self._entries(pr.next, hi)) if pr.next <= hi else ()
        self._send(
            AppendEntries(
                self.id,
                peer,
                self.term,
                prev,
                prev_term,
                ents,
                self.commit_index,
                self._read_seq,
            )
        )
        if pr.probing:
            pr.paused = True
        elif ents:
            pr.next = ents[-1].index + 1  # optimistic pipelining

    def _broadcast_append(self) -> None:
        for p in self._progress:
            self._send_append(p)

    def _broadcast_heartbeat(self) -> None:
        for p, pr in self._progress.items():
            pr.paused = False
            if (
                not pr.probing
                and pr.match < self.last_index
                and pr.match == pr.match_at_last_heartbeat
            ):
                # no progress for a whole heartbeat interval: assume loss and
                # retransmit from the last acknowledged point.
                pr.next = pr.match + 1
                pr.probing = True
            pr.match_at_last_heartbeat = pr.match
            self._send_append(p, heartbeat=True)

    def _maybe_commit(self) -> None:
        if self.role is not Role.LEADER:
            return
        matches = [
            self.last_index if v == self.id else self._progress[v].match for v in self.voters
        ]
        if not matches:
            return
        matches.sort(reverse=True)
        n = matches[self._quorum() - 1]
        if n <= self.commit_index:
            return
        # [INV-COMMIT-CURRENT-TERM] only entries of the current term are
        # committed by counting replicas (Raft paper section 5.4.2).
        if self.term_at(n) != self.term and not self.cfg.unsafe_commit_previous_term:
            return
        self.commit_index = n
        if self._reads_waiting_commit and self.term_at(n) == self.term:
            waiting, self._reads_waiting_commit = self._reads_waiting_commit, []
            for r in waiting:
                self._register_read(r)
        if self.id not in self.voters and self._config_index <= self.commit_index:
            # we were removed and the removal is committed: step down.
            self._need_broadcast = False
            self._broadcast_append()  # let followers learn the commit index
            self._become_follower(self.term, None)

    # ----------------------------------------------------------------- step
    def step(self, m: Message) -> None:
        if m.term > self.term:
            if isinstance(m, RequestVote):
                if self._in_lease():
                    return  # sticky leader: ignore possibly disruptive server
                if m.pre_vote:
                    self._handle_request_vote(m)
                    return
            if isinstance(m, RequestVoteResp) and m.pre_vote and m.granted:
                pass  # granted pre-votes carry the proposed (future) term
            else:
                leader = m.src if isinstance(m, (AppendEntries, InstallSnapshot)) else None
                self._become_follower(m.term, leader)
        elif m.term < self.term:
            if isinstance(m, (AppendEntries, InstallSnapshot)):
                # tell the stale leader about the newer term
                self._send(AppendEntriesResp(self.id, m.src, self.term, False, 0, 0))
            elif isinstance(m, RequestVote):
                self._send(RequestVoteResp(self.id, m.src, self.term, False, m.pre_vote))
            return

        if isinstance(m, AppendEntries):
            self._handle_append(m)
        elif isinstance(m, AppendEntriesResp):
            self._handle_append_resp(m)
        elif isinstance(m, RequestVote):
            self._handle_request_vote(m)
        elif isinstance(m, RequestVoteResp):
            self._handle_vote_resp(m)
        elif isinstance(m, InstallSnapshot):
            self._handle_install_snapshot(m)
        elif isinstance(m, InstallSnapshotResp):
            self._handle_snapshot_resp(m)

    def _handle_request_vote(self, m: RequestVote) -> None:
        up_to_date = (m.last_log_term, m.last_log_index) >= (self.last_term, self.last_index)
        up_to_date = up_to_date or self.cfg.unsafe_skip_log_check
        if m.pre_vote:
            grant = up_to_date and m.term > self.term
            self._send(RequestVoteResp(self.id, m.src, m.term if grant else self.term, grant, True))
            return
        can_vote = self.voted_for == m.src or (self.voted_for is None and self.leader_id is None)
        # [INV-ELECTION-RESTRICTION]
        grant = can_vote and up_to_date
        if grant:
            self._set_hard_state(self.term, m.src)
            self._reset_election_timer()
        self._send(RequestVoteResp(self.id, m.src, self.term, grant, False))

    def _handle_vote_resp(self, m: RequestVoteResp) -> None:
        if m.pre_vote:
            if self.role is not Role.PRE_CANDIDATE or m.term != self.term + 1:
                return
        elif self.role is not Role.CANDIDATE or m.term != self.term:
            return
        if not m.granted or m.src not in self.voters:
            return
        self._votes.add(m.src)
        if len(self._votes) >= self._quorum():
            if m.pre_vote:
                self._become_candidate()
            else:
                self._become_leader()

    def _accept_leader(self, leader: NodeId) -> None:
        if self.role is not Role.FOLLOWER:
            self._become_follower(self.term, leader)
        self.leader_id = leader
        self._election_elapsed = 0
        self._leader_contact_elapsed = 0

    def _handle_append(self, m: AppendEntries) -> None:
        self._accept_leader(m.src)
        prev, prev_term, ents = m.prev_index, m.prev_term, m.entries

        def reply(success: bool, match: int, hint: int = 0) -> None:
            self._send(
                AppendEntriesResp(self.id, m.src, self.term, success, match, hint, m.read_ctx)
            )

        if prev < self.commit_index:
            # Entries up to our commit index are committed and therefore equal
            # to the leader's (Leader Completeness); skip them.
            skip = self.commit_index - prev
            if skip >= len(ents):
                reply(True, self.commit_index)
                return
            ents = ents[skip:]
            prev = self.commit_index
            t = self.term_at(prev)
            assert t is not None
            prev_term = t
        if prev > self.last_index:
            reply(False, 0, self.last_index + 1)
            return
        t = self.term_at(prev)
        if t != prev_term:
            hint = prev
            while hint - 1 > self.commit_index and self.term_at(hint - 1) == t:
                hint -= 1
            reply(False, 0, hint)
            return
        # [INV-LOG-MATCHING] prev matches; append, truncating only on conflict
        for i, e in enumerate(ents):
            if e.index <= self.last_index:
                if self.term_at(e.index) == e.term:
                    continue
                self._truncate(e.index)
            self._append(list(ents[i:]))
            break
        last_new = prev + len(ents)
        if m.commit > self.commit_index:
            self.commit_index = min(m.commit, last_new)
        reply(True, last_new)

    def _handle_append_resp(self, m: AppendEntriesResp) -> None:
        if self.role is not Role.LEADER:
            return
        pr = self._progress.get(m.src)
        if pr is None:
            return
        pr.recent_active = True
        self._read_ack(m.src, m.read_ctx)
        if m.success:
            if m.match_index > pr.match:
                pr.match = m.match_index
                self._maybe_commit()
                if self.role is not Role.LEADER:
                    return
            pr.next = max(pr.next, pr.match + 1)
            pr.probing = False
            pr.paused = False
            if pr.next <= self.last_index:
                self._send_append(m.src)
        else:
            pr.next = max(pr.match + 1, min(m.hint_index, self.last_index + 1))
            pr.probing = True
            pr.paused = False
            self._send_append(m.src)

    def _handle_install_snapshot(self, m: InstallSnapshot) -> None:
        self._accept_leader(m.src)
        s = m.snapshot
        if s.index <= self.commit_index:
            self._send(
                InstallSnapshotResp(self.id, m.src, self.term, self.commit_index, m.read_ctx)
            )
            return
        if self.term_at(s.index) == s.term:
            keep = tuple(self.log[s.index - self.snap.index :])
        else:
            keep = ()
        self.snap = s
        self.log = list(keep)
        self.commit_index = s.index
        self.applied = s.index
        self._ready.storage_ops.append(SaveSnapshot(s, keep))
        self._ready.restore = s
        self._ready.committed = []
        self._recompute_config()
        self._send(InstallSnapshotResp(self.id, m.src, self.term, s.index, m.read_ctx))

    def _handle_snapshot_resp(self, m: InstallSnapshotResp) -> None:
        if self.role is not Role.LEADER:
            return
        pr = self._progress.get(m.src)
        if pr is None:
            return
        pr.recent_active = True
        self._read_ack(m.src, m.read_ctx)
        pr.snapshot_inflight = False
        if m.match_index > pr.match:
            pr.match = m.match_index
            self._maybe_commit()
            if self.role is not Role.LEADER:
                return
        pr.next = max(pr.next, pr.match + 1)
        pr.probing = False
        pr.paused = False
        if pr.next <= self.last_index:
            self._send_append(m.src)

    # ---------------------------------------------------------------- ready
    def has_ready(self) -> bool:
        return (
            not self._ready.empty()
            or self.commit_index > self.applied
            or (self.role is Role.LEADER and (self._need_broadcast or bool(self._unsent_reads)))
        )

    def take_ready(self) -> Ready:
        if self.role is Role.LEADER:
            if self._unsent_reads:
                self._read_seq += 1
                self._read_batches.append(_ReadBatch(self._read_seq, self._unsent_reads, {self.id}))
                self._unsent_reads = []
                self._need_broadcast = False
                for p in self._progress:
                    self._progress[p].paused = False
                    self._send_append(p, heartbeat=True)
            elif self._need_broadcast:
                self._need_broadcast = False
                self._broadcast_append()
        if self.commit_index > self.applied:
            self._ready.committed.extend(self._entries(self.applied + 1, self.commit_index))
            self.applied = self.commit_index
        r, self._ready = self._ready, Ready()
        return r

    def status(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "role": self.role.value,
            "term": self.term,
            "leader": self.leader_id,
            "commit_index": self.commit_index,
            "applied": self.applied,
            "last_index": self.last_index,
            "snapshot_index": self.snap.index,
            "voters": list(self.voters),
        }
