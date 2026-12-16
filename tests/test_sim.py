"""The simulator itself: determinism, a few seeds per profile, and proof that
the harness catches every deliberately broken variant. The big seed sweeps
run in CI via ``python -m raftkv.sim`` (see .github/workflows/ci.yml)."""

from __future__ import annotations

import pytest

from raftkv.sim.simulator import PROFILES, config_for, run_seed


def test_same_seed_same_run() -> None:
    a = run_seed(11, config_for("default"))
    b = run_seed(11, config_for("default"))
    assert a.stats == b.stats
    assert [(o.client, o.kind, o.key, o.output, o.call, o.ret) for o in a.history] == [
        (o.client, o.kind, o.key, o.output, o.call, o.ret) for o in b.history
    ]


def test_different_seeds_differ() -> None:
    assert run_seed(1, config_for("default")).stats != run_seed(2, config_for("default")).stats


@pytest.mark.parametrize("profile", sorted(PROFILES))
def test_profiles_pass(profile: str) -> None:
    for seed in range(5):
        res = run_seed(seed, config_for(profile, duration_ms=8000))
        assert res.ok, f"seed {seed}: {res.error}"
        assert res.stats["ops_ok"] > 20  # progress, even under 20% loss


def _first_failure(profile: str, broken: str, seeds: range, **over: object) -> int | None:
    for s in seeds:
        if not run_seed(s, config_for(profile, broken, **over)).ok:
            return s
    return None


@pytest.mark.parametrize(
    ("broken", "profile", "seeds", "over"),
    [
        ("local-reads", "default", range(5), {}),
        ("no-dedup", "default", range(5), {}),
        ("leader-local-reads", "default", range(300), {}),
        ("no-fsync", "crashy", range(300), {}),
    ],
)
def test_broken_variant_is_caught(
    broken: str, profile: str, seeds: range, over: dict[str, object]
) -> None:
    seed = _first_failure(profile, broken, seeds, **over)
    assert seed is not None, f"{broken} survived {len(seeds)} seeds: the harness is blind"
    res = run_seed(seed, config_for(profile, broken, **over))
    assert res.error  # and the failure reproduces from the seed alone
