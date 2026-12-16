"""Raft paper, Figure 8: a leader must not commit an entry from a previous
term by counting replicas. This replays the schedule exactly against the pure
core, once with the real rule and once with the deliberately broken one."""

from __future__ import annotations

import pytest

from raftkv.raft.messages import AppendEntries, Message
from raftkv.raft.node import Role

from .harness import Cluster


def figure8(unsafe: bool) -> Cluster:
    c = Cluster(
        5,
        pre_vote=False,
        check_quorum=False,
        max_entries_per_append=1,
        unsafe_commit_previous_term=unsafe,
    )
    everyone = {1, 2, 3, 4, 5}

    # S1 leads term 1 and replicates its no-op (index 1) everywhere.
    c.tick_until(1, Role.LEADER, everyone)
    assert c[1].term == 1

    # (a) S1 appends X at index 2 but only S2 receives it.
    c[1].propose("X")
    c.run({1, 2})
    assert c[2].last_index == 2

    # (b) S1 crashes. S5 wins term 2 with votes from S3, S4 and appends its
    #     own no-op at index 2, which nobody receives.
    c.tick_until(5, Role.LEADER, {3, 4, 5}, drop=lambda m: isinstance(m, AppendEntries))
    assert c[5].term == 2 and c[5].term_at(2) == 2

    # (c) S5 crashes. S1 restarts and wins term 3 (S2, S3, S4), then
    #     replicates X (index 2, term 1) to S3 and S4 -- but not its own
    #     term-3 no-op at index 3.
    def hold_index3(m: Message) -> bool:
        return (
            isinstance(m, AppendEntries)
            and any(e.index == 3 for e in m.entries)
            and c[m.dst].last_index >= 2
        )

    c.restart(1)
    c.tick_until(1, Role.LEADER, {1, 2, 3, 4}, drop=hold_index3)
    assert c[1].term == 3
    c.run({1, 2, 3, 4}, drop=hold_index3)
    assert [c[i].term_at(2) for i in (1, 2, 3, 4)] == [1, 1, 1, 1]  # X on a majority

    # (d) S1 crashes again. S5 (log ends with term 2 > term 1) wins term 4 and
    #     overwrites index 2 everywhere.
    c.restart(5)
    c.tick_until(5, Role.LEADER, {2, 3, 4, 5})
    c.run({2, 3, 4, 5})
    assert all(c[i].term_at(2) == 2 for i in (2, 3, 4, 5))
    return c


def test_figure8_safe_rule_does_not_commit_old_term_entry() -> None:
    c = figure8(unsafe=False)
    assert 2 not in c.applied[1], "S1 must not have committed X"
    c.check_state_machine_safety()


def test_figure8_unsafe_rule_loses_a_committed_entry() -> None:
    c = figure8(unsafe=True)
    assert c.applied[1][2].data == "X", "broken S1 committed X ..."
    with pytest.raises(AssertionError, match="index 2"):
        c.check_state_machine_safety()  # ... which S5 then overwrote
