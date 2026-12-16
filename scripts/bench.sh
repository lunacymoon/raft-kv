#!/usr/bin/env bash
# Reproduces the numbers in docs/benchmarks.md.
#
#   scripts/bench.sh            # ~15 minutes; results in results/bench.jsonl
#   DUR=5 scripts/bench.sh      # quicker, noisier
#
# Every configuration starts from empty volumes. The load generator runs in a
# container on the same Docker network, spread over 4 processes.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$PATH:/Applications/Docker.app/Contents/Resources/bin:$HOME/.docker/bin"

DUR=${DUR:-15}
DC="docker compose -p raftkv"
OUT=results/bench.jsonl
mkdir -p results
: > "$OUT"

P3="1=r1:7000,2=r2:7000,3=r3:7000"
C3="1=n1:9000,2=n2:9000,3=n3:9000"
P5="1=r1:7000,2=r2:7000,3=r3:7000,4=r4:7000,5=r5:7000"
C5="1=n1:9000,2=n2:9000,3=n3:9000,4=n4:9000,5=n5:9000"

cluster() {  # cluster NODES FSYNC(0/1) BATCH(0/1)
  $DC down -v --remove-orphans >/dev/null 2>&1 || true
  if [ "$1" = 3 ]; then PEERS=$P3; CL=$C3; NODES="n1 n2 n3"; else PEERS=$P5; CL=$C5; NODES="n1 n2 n3 n4 n5"; fi
  RAFTKV_PEERS=$PEERS RAFTKV_NO_FSYNC=$((1 - $2)) RAFTKV_NO_BATCH=$((1 - $3)) \
    $DC up -d $NODES >/dev/null 2>&1
  sleep 3
  LABEL="nodes=$1 fsync=$2 batch=$3"
}

run() {  # run MIX CLIENTS
  $DC run --rm -e RAFTKV_CLUSTER="$CL" tools python -m raftkv.tools.bench \
    --cluster "$CL" --label "$LABEL" --mix "$1" --clients "$2" --duration "$DUR" --procs 4 \
    2>/dev/null | tail -1 | tee -a "$OUT"
}

$DC build -q

for n in 3 5; do
  cluster "$n" 1 1
  for c in 1 4 16 64 128; do run put "$c"; done
  for c in 16 128; do run get "$c"; done
  run mixed 128
done

cluster 3 0 1          # fsync off: what durability costs
for c in 1 16 128; do run put "$c"; done

cluster 3 1 0          # one fsync per event: what group commit buys
for c in 1 16 128; do run put "$c"; done

for n in 3 5; do       # failover
  cluster "$n" 1 1
  python3 scripts/failover.py --nodes "$n" --rounds 10 --out "results/failover-$n.json"
done
$DC down -v >/dev/null 2>&1
