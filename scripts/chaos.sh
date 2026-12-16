#!/usr/bin/env bash
# Jepsen-style test of the real 5-node Docker cluster.
#
#   scripts/chaos.sh [DURATION_SECONDS] [SEED]
#   UNSAFE=1 scripts/chaos.sh 60       # deliberately broken: leaders answer
#                                      # reads locally (no ReadIndex) and
#                                      # check-quorum is off, so a partitioned
#                                      # leader keeps answering -> expect FAIL
#
# Why check-quorum is off in the UNSAFE run: with it on, an isolated leader
# steps down within ~150-300 ms, before the majority can elect a successor,
# which hides the missing ReadIndex almost always (see docs/design.md).
#
# A workload container runs 10 concurrent clients doing get/put/cas/delete and
# records every operation. Meanwhile this script injects faults:
#   kill   - SIGKILL a node (often the leader), restart it a few seconds later
#   isolate- cut a node off from its peers (the raft network) while clients
#            can still reach it, reconnect later
#   pause  - freeze the leader (docker pause) for 0.3-0.9 s: a GC pause. The
#            rest elect a new leader meanwhile; the deposed leader wakes up with
#            client requests queued and must not answer them from stale state.
# At the end all faults are healed and the history is checked for
# linearizability. Exit code 0 iff it is linearizable.
set -euo pipefail
cd "$(dirname "$0")/.."

DURATION=${1:-60}
SEED=${2:-$RANDOM}
RANDOM=$SEED
P=raftkv
NET=${P}_raft
DC="docker compose -p $P"
CLUSTER="1=n1:9000,2=n2:9000,3=n3:9000,4=n4:9000,5=n5:9000"
mkdir -p results
LOG=results/chaos.log
: > "$LOG"
say() { echo "$(date +%T) $*" | tee -a "$LOG"; }

container() { echo "${P}-n$1-1"; }

leader() {
  for i in 1 2 3 4 5; do
    if curl -s -m 0.3 "localhost:910$i/status" 2>/dev/null | grep -q '"role": "leader"'; then
      echo "$i"; return
    fi
  done
  echo $((RANDOM % 5 + 1))
}

heal() {
  for i in 1 2 3 4 5; do
    c=$(container "$i")
    docker unpause "$c" >/dev/null 2>&1 || true
    docker network connect --alias "r$i" "$NET" "$c" >/dev/null 2>&1 || true
    docker start "$c" >/dev/null 2>&1 || true
  done
}

say "seed=$SEED duration=${DURATION}s unsafe=${UNSAFE:-0}"
$DC down -v --remove-orphans >/dev/null 2>&1 || true
RAFTKV_UNSAFE_LEADER_LOCAL_READS=${UNSAFE:-0} RAFTKV_NO_CHECK_QUORUM=${UNSAFE:-0} $DC up -d --build n1 n2 n3 n4 n5 >/dev/null 2>&1
sleep 3
$DC run -d --name ${P}-workload tools python -m raftkv.tools.workload \
  --cluster "$CLUSTER" --duration "$DURATION" --clients 10 --keys 5 --seed "$SEED" \
  --out /results/history.jsonl >/dev/null
trap 'docker rm -f ${P}-workload >/dev/null 2>&1 || true' EXIT

END=$((SECONDS + DURATION - 8))   # stop injecting a little before the workload ends
while [ $SECONDS -lt $END ]; do
  sleep $((RANDOM % 4 + 2))
  l=$(leader)
  victim=$(( RANDOM % 3 != 0 ? l : RANDOM % 5 + 1 ))
  c=$(container "$victim")
  case $((RANDOM % 4)) in
    0) say "kill -9 n$victim (leader n$l)"
       docker kill -s KILL "$c" >/dev/null
       sleep $((RANDOM % 4 + 1)); docker start "$c" >/dev/null; say "restart n$victim" ;;
    1|3) say "isolate n$victim (leader n$l)"
       docker network disconnect "$NET" "$c" >/dev/null
       sleep $((RANDOM % 5 + 2))
       docker network connect --alias "r$victim" "$NET" "$c" >/dev/null; say "reconnect n$victim" ;;
    2) pause=$(printf '0.%d' $((RANDOM % 7 + 3)))   # 0.3-0.9 s: long enough for an
       say "pause leader n$l for ${pause}s"           # election, short enough that
       docker pause "$(container "$l")" >/dev/null     # clients are still waiting
       sleep "$pause"; docker unpause "$(container "$l")" >/dev/null; say "unpause n$l" ;;
  esac
done
heal
say "faults healed; waiting for the workload to finish"
code=$(docker wait ${P}-workload)
docker logs ${P}-workload 2>&1 | tee -a "$LOG"
say "workload exit code $code (0 = linearizable)"
exit "$code"
