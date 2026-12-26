#!/usr/bin/env bash
# Regenerates every file in results/. Takes a few minutes on a laptop. The two
# traces run side by side; set PARALLEL=1 to use less of the machine.
# Philly is replayed over its seven busy weeks (days 42 to 91), when the
# original cluster was close to full.
set -euo pipefail
cd "$(dirname "$0")/.."
bin=$(mktemp -d)/gpusched.exe
go build -o "$bin" ./cmd/gpusched
par=${PARALLEL:-3}

philly() {
  local out=$1; shift
  echo "$out"
  "$bin" simulate --quiet --parallel "$par" --trace traces/philly-jobs.csv.gz --cluster traces/philly-cluster.json \
    --from-day 42 --days 49 --out "results/$out.json" "$@" >/dev/null
}
pai() {
  local out=$1; shift
  echo "$out"
  "$bin" simulate --quiet --parallel "$par" --trace traces/pai-jobs.csv.gz --cluster traces/pai-cluster.json \
    --out "results/$out.json" "$@" >/dev/null
}

# The five schedulers, at two levels of load on Philly and as recorded on PAI.
(
  pai pai
  pai pai-estimate-error --scheduler drf-topo-backfill --estimate-sigma 1
  pai pai-no-reservation --scheduler drf-topo --no-reservation
  pai pai-window64 --scheduler drf-topo-backfill --window 64
) &
philly philly-load80 --load 0.8
philly philly-load95 --load 0.95

# What each setting is worth.
philly philly-load95-no-aging --load 0.95 --scheduler drf --aging 0
philly philly-load95-no-reservation --load 0.95 --scheduler drf-topo --no-reservation
philly philly-load80-spread20 --load 0.8 --scheduler drf,drf-topo --spread-penalty 0.2

# Idle GPUs: detect only, reclaim from teams over quota, reclaim from anyone.
for policy in none over-quota backlog; do
  philly "philly-load95-idle-$policy" --load 0.95 --scheduler drf-topo-backfill --idle --reclaim "$policy"
done
wait $!
