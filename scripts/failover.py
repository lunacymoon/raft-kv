"""Measure leader failover on the Docker cluster (run on the host, any Python >= 3.8).

    python3 scripts/failover.py --nodes 5 --rounds 10

Each round: find the leader, SIGKILL its container, then poll every node's
/status as fast as possible and record

* election:  kill -> some other node reports itself leader in a higher term
* write:     kill -> the first PUT acknowledged by the new leader

Times are measured from *issuing* `docker kill`, so they include the CLI's
own latency (~150 ms on Docker Desktop) and are upper bounds.

then restart the killed node and wait for the cluster to settle. Uses only the
standard library and the docker CLI.
"""

import argparse
import json
import statistics
import subprocess
import time
import urllib.error
import urllib.request


def status(port: int, timeout: float = 0.2):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/status", timeout=timeout) as r:
            return json.loads(r.read())
    except (OSError, ValueError):
        return None


def put(port: int, value: str) -> bool:
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/kv/failover",
        data=json.dumps({"value": value}).encode(),
        method="PUT",
    )
    try:
        with urllib.request.urlopen(req, timeout=0.3) as r:
            return r.status == 200
    except (OSError, ValueError, urllib.error.HTTPError):
        return False


def leader(nodes):
    for i in nodes:
        st = status(9100 + i)
        if st and st["role"] == "leader":
            return i, st["term"]
    return None, None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--nodes", type=int, default=5)
    ap.add_argument("--rounds", type=int, default=10)
    ap.add_argument("--project", default="raftkv")
    ap.add_argument("--out", default="results/failover.json")
    a = ap.parse_args()
    nodes = list(range(1, a.nodes + 1))
    elections, writes = [], []
    for rnd in range(a.rounds):
        for _ in range(100):
            lid, term = leader(nodes)
            if lid:
                break
            time.sleep(0.1)
        assert lid, "no leader"
        time.sleep(1.0)  # steady state
        lid, term = leader(nodes)
        others = [i for i in nodes if i != lid]
        t0 = time.monotonic()
        subprocess.run(
            ["docker", "kill", "-s", "KILL", f"{a.project}-n{lid}-1"],
            check=True,
            capture_output=True,
        )
        t_kill = time.monotonic()
        elected = wrote = None
        while time.monotonic() - t_kill < 10 and (elected is None or wrote is None):
            for i in others:
                st = status(9100 + i, 0.1)
                if st and st["role"] == "leader" and st["term"] > term:
                    if elected is None:
                        elected = time.monotonic() - t_kill
                    if wrote is None and put(9100 + i, str(rnd)):
                        wrote = time.monotonic() - t_kill
        kill_lat = t_kill - t0
        # The container died somewhere between issuing `docker kill` (t0) and
        # the command returning (t_kill): report from t0 (upper bound, used in
        # the docs) and note the kill latency.
        elections.append(elected + kill_lat)
        writes.append(wrote + kill_lat)
        print(
            f"round {rnd}: killed n{lid} (term {term}); docker kill took "
            f"{kill_lat * 1000:.0f} ms; from issuing the kill: new leader after "
            f"{(elected + kill_lat) * 1000:.0f} ms, first write after "
            f"{(wrote + kill_lat) * 1000:.0f} ms",
            flush=True,
        )
        subprocess.run(
            ["docker", "start", f"{a.project}-n{lid}-1"], check=True, capture_output=True
        )
        time.sleep(2.0)

    def summary(xs):
        xs = sorted(x * 1000 for x in xs)
        return {
            "min": round(xs[0]),
            "median": round(statistics.median(xs)),
            "max": round(xs[-1]),
            "all": [round(x) for x in xs],
        }

    out = {
        "nodes": a.nodes,
        "rounds": a.rounds,
        "election_ms": summary(elections),
        "first_write_ms": summary(writes),
    }
    print(json.dumps(out))
    with open(a.out, "w") as f:
        json.dump(out, f, indent=1)


if __name__ == "__main__":
    main()
