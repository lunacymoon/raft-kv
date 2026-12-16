"""Scripted scenarios against the pure Raft core."""

from __future__ import annotations

import pytest

from raftkv.raft.messages import AppendEntries, EntryKind, RequestVote
from raftkv.raft.node import NotLeader, Role

from .harness import Cluster

ALL3 = {1, 2, 3}
ALL5 = {1, 2, 3, 4, 5}


def test_single_node_commits_immediately() -> None:
    c = Cluster(1)
    c.tick_until(1, Role.LEADER, {1})
    c[1].propose("a")
    c.run({1})
    assert [e.data for e in c.applied[1].values()] == [None, "a"]


def test_election_and_replication() -> None:
    c = Cluster(3)
    c.tick_until(1, Role.LEADER, ALL3)
    for v in "abc":
        c[1].propose(v)
    c.run(ALL3)
    # followers learn the commit index on the next append/heartbeat
    for _ in range(c.cfg.heartbeat_ticks):
        c[1].tick()
    c.run(ALL3)
    for i in ALL3:
        assert [e.data for e in c.applied[i].values() if e.kind is EntryKind.COMMAND] == list("abc")
    c.check_state_machine_safety()


def test_follower_rejects_proposals() -> None:
    c = Cluster(3)
    c.tick_until(1, Role.LEADER, ALL3)
    with pytest.raises(NotLeader):
        c[2].propose("x")


def test_conflicting_uncommitted_suffix_is_overwritten() -> None:
    c = Cluster(3, pre_vote=False, check_quorum=False)
    c.tick_until(1, Role.LEADER, ALL3)
    # n1 appends two entries nobody receives
    c[1].propose("lost-1")
    c[1].propose("lost-2")
    c[1].take_ready()
    # n2 becomes leader in a new term and commits its own entries
    c.restart(1)
    c.tick_until(2, Role.LEADER, {2, 3})
    c[2].propose("kept")
    c.run({2, 3})
    # n1 comes back: its divergent suffix must be replaced
    for _ in range(c.cfg.heartbeat_ticks):
        c[2].tick()
    c.run(ALL3)
    assert [c[1].entry_at(i).data for i in range(2, c[1].last_index + 1)] == [
        c[2].entry_at(i).data for i in range(2, c[2].last_index + 1)
    ]
    assert "lost-1" not in [c[1].entry_at(i).data for i in range(2, c[1].last_index + 1)]
    c.check_state_machine_safety()


def test_prevote_stops_term_inflation_from_partitioned_node() -> None:
    c = Cluster(3)
    c.tick_until(1, Role.LEADER, ALL3)
    term = c[1].term
    # n3 is partitioned and keeps timing out
    for _ in range(500):
        c[3].tick()
        c.run({3})
    assert c[3].term == term, "pre-vote must not bump the term without a quorum"
    # it rejoins: the leader is not disturbed
    c.run(ALL3)
    assert c[1].role is Role.LEADER and c[1].term == term


def test_without_prevote_partitioned_node_disrupts() -> None:
    c = Cluster(3, pre_vote=False, check_quorum=False)
    c.tick_until(1, Role.LEADER, ALL3)
    term = c[1].term
    for _ in range(200):
        c[3].tick()
        c.run({3})
    assert c[3].term > term  # the classic disruption pre-vote exists to prevent


def test_leader_stickiness_ignores_vote_requests() -> None:
    c = Cluster(3)
    c.tick_until(1, Role.LEADER, ALL3)
    term = c[1].term
    # a RequestVote with a higher term arrives while n2 hears from the leader
    c[2].step(RequestVote(3, 2, term + 5, 10**6, term + 4))
    assert c[2].term == term
    assert not c[2].take_ready().messages


def test_check_quorum_leader_steps_down_when_isolated() -> None:
    c = Cluster(3)
    c.tick_until(1, Role.LEADER, ALL3)
    for _ in range(c.cfg.election_timeout_min * 2 + 1):
        c[1].tick()
        c.run({1})
    assert c[1].role is Role.FOLLOWER


def test_read_index_needs_a_quorum_round() -> None:
    c = Cluster(3)
    c.tick_until(1, Role.LEADER, ALL3)
    c[1].read_index("r1")
    r = c[1].take_ready()
    assert not r.read_states, "must not answer before hearing from a majority"
    hb = [m for m in r.messages if isinstance(m, AppendEntries)]
    assert hb and all(m.read_ctx > 0 for m in hb)
    for m in hb:
        c[m.dst].step(m)
    c.run(ALL3)
    # the harness drained the ready; re-issue and inspect directly
    c[1].read_index("r2")
    r = c[1].take_ready()
    for m in r.messages:
        c[m.dst].step(m)
    resps = [m for i in (2, 3) for m in c[i].take_ready().messages]
    for m in resps:
        c[1].step(m)
    assert [rs.read_id for rs in c[1].take_ready().read_states] == ["r2"]


def test_isolated_leader_cannot_complete_read_index() -> None:
    c = Cluster(3)
    c.tick_until(1, Role.LEADER, ALL3)
    c[1].read_index("stale?")
    served, dropped = [], []
    for _ in range(100):
        c[1].tick()
        r = c[1].take_ready()  # its messages go nowhere: n1 is isolated
        served += r.read_states
        dropped += r.dropped_reads
    assert not served
    # check-quorum deposes it and the read is failed back to the caller
    assert c[1].role is not Role.LEADER and dropped == ["stale?"]


def test_read_index_waits_for_current_term_commit() -> None:
    c = Cluster(3)
    c.tick_until(1, Role.LEADER, ALL3, drop=lambda m: isinstance(m, AppendEntries))
    assert c[1].role is Role.LEADER and c[1].commit_index == 0
    c[1].read_index("early")
    c[1].take_ready()
    assert c[1]._reads_waiting_commit == ["early"]


def test_lagging_follower_catches_up_via_snapshot() -> None:
    c = Cluster(3)
    c.tick_until(1, Role.LEADER, ALL3)
    for i in range(20):
        c[1].propose(f"v{i}")
    c.run({1, 2})
    c[1].compact(c[1].applied, {"state": "at-applied"})
    assert c[1].snap.index > 0
    for _ in range(c.cfg.heartbeat_ticks):
        c[1].tick()
    c.run(ALL3)
    restored = c.restores[3]
    assert restored and restored[0].data == {"state": "at-applied"}
    assert c[3].last_index == c[1].last_index


def test_membership_add_and_remove() -> None:
    c = Cluster(4)
    # start with voters {1,2,3}; n4 boots with no voters (joining)
    from raftkv.raft.node import RaftNode

    for i in (1, 2, 3):
        c.nodes[i] = RaftNode(i, c.cfg, c[i].rng, Cluster.fresh_state((1, 2, 3)))
    c.nodes[4] = RaftNode(4, c.cfg, c[4].rng, Cluster.fresh_state(()))
    c.tick_until(1, Role.LEADER, {1, 2, 3, 4})
    c[1].propose("x")
    c.run({1, 2, 3, 4})
    c[1].propose_config((1, 2, 3, 4))
    with pytest.raises(ValueError, match="in progress"):
        c[1].propose_config((1, 2, 3))
    c.run({1, 2, 3, 4})
    assert c[1].voters == (1, 2, 3, 4)
    for _ in range(c.cfg.heartbeat_ticks):
        c[1].tick()
    c.run({1, 2, 3, 4})
    assert c[4].voters == (1, 2, 3, 4)
    with pytest.raises(ValueError, match="single-server"):
        c[1].propose_config((1, 2))
    # remove the leader itself: it steps down once the change commits
    c[1].propose_config((2, 3, 4))
    c.run({1, 2, 3, 4})
    assert c[1].role is Role.FOLLOWER
    assert 1 not in c[2].voters
    # the remaining voters elect a new leader once their lease runs out
    for _ in range(200):
        for i in (2, 3, 4):
            c[i].tick()
        c.run({2, 3, 4})
        if c.leader() in (2, 3, 4):
            break
    assert c.leader() in (2, 3, 4)
    c[c.leader()].propose("after")  # type: ignore[index]
    c.run({1, 2, 3, 4})
    c.check_state_machine_safety()
