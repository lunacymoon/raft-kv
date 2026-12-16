"""Run deterministic simulations.

    python -m raftkv.sim --seed 42                      # one seed, verbose
    python -m raftkv.sim --seeds 0:500 --jobs 8         # a sweep
    python -m raftkv.sim --seeds 0:50 --profile lossy
    python -m raftkv.sim --seeds 0:50 --broken local-reads --expect-failure
    python -m raftkv.sim --seed 7 --trace | less         # full event trace

Every failure prints the exact command that reproduces it.
"""

from __future__ import annotations

import argparse
import multiprocessing as mp
import sys
import time
from typing import Any

from .simulator import BROKEN, PROFILES, SimResult, config_for, run_seed


def _parse_seeds(a: argparse.Namespace) -> list[int]:
    if a.seed is not None:
        return [a.seed]
    lo, hi = a.seeds.split(":")
    return list(range(int(lo), int(hi)))


def _one(args: tuple[int, str, str | None, dict[str, Any]]) -> SimResult:
    seed, profile, broken, over = args
    res = run_seed(seed, config_for(profile, broken, **over))
    res.history = []  # don't ship histories between processes
    return res


def _repro(seed: int, profile: str, broken: str | None, over: dict[str, Any]) -> str:
    cmd = f"python -m raftkv.sim --seed {seed} --profile {profile}"
    if broken:
        cmd += f" --broken {broken}"
    for k, v in over.items():
        cmd += f" --set {k}={v}"
    return cmd


def main() -> None:
    ap = argparse.ArgumentParser(
        prog="python -m raftkv.sim",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument("--seed", type=int)
    ap.add_argument("--seeds", default="0:100", help="half-open range lo:hi")
    ap.add_argument("--profile", default="default", choices=sorted(PROFILES))
    ap.add_argument("--broken", choices=sorted(BROKEN))
    ap.add_argument(
        "--set",
        action="append",
        default=[],
        metavar="FIELD=VALUE",
        help="override a SimConfig field, e.g. --set duration_ms=5000",
    )
    ap.add_argument("--jobs", type=int, default=1)
    ap.add_argument("--trace", action="store_true", help="print the event trace (single seed)")
    ap.add_argument(
        "--expect-failure",
        action="store_true",
        help="exit 0 iff at least one seed fails (for broken variants)",
    )
    a = ap.parse_args()

    over: dict[str, Any] = {}
    for kv in a.set:
        k, v = kv.split("=", 1)
        over[k] = (
            int(v)
            if v.lstrip("-").isdigit()
            else (float(v) if v.replace(".", "", 1).isdigit() else v in ("1", "true", "True"))
        )
    seeds = _parse_seeds(a)

    if a.seed is not None:
        res = run_seed(a.seed, config_for(a.profile, a.broken, **over), trace=a.trace)
        if a.trace:
            print("\n".join(res.stats.pop("trace")))
        print(res.summary())
        if not res.ok:
            print(res.error)
        sys.exit(0 if res.ok != a.expect_failure else 1)

    t0 = time.time()
    work = [(s, a.profile, a.broken, over) for s in seeds]
    failures: list[SimResult] = []
    totals = {
        "ops_ok": 0,
        "crashes": 0,
        "partitions": 0,
        "leader_changes": 0,
        "snap_installs": 0,
        "config_changes": 0,
    }
    with mp.Pool(a.jobs) if a.jobs > 1 else _Serial() as pool:
        for res in pool.imap_unordered(_one, work):
            for k in totals:
                totals[k] += res.stats.get(k, 0)
            if not res.ok:
                failures.append(res)
                print(f"FAIL seed={res.seed}: {(res.error or '').splitlines()[0]}", flush=True)
                print(f"  reproduce: {_repro(res.seed, a.profile, a.broken, over)}", flush=True)
    dt = time.time() - t0
    label = a.profile + (f" + broken={a.broken}" if a.broken else "")
    print(
        f"{len(seeds)} seeds [{label}] in {dt:.1f}s: {len(failures)} failed; "
        + ", ".join(f"{k}={v}" for k, v in totals.items())
    )
    if a.expect_failure:
        sys.exit(0 if failures else 1)
    sys.exit(1 if failures else 0)


class _Serial:
    def __enter__(self) -> _Serial:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def imap_unordered(self, fn: Any, it: Any) -> Any:
        return map(fn, it)


if __name__ == "__main__":
    main()
