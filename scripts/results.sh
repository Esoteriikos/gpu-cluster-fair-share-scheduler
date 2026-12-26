#!/usr/bin/env bash
# Regenerates every file in results/. Takes about ten minutes. The two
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

# The schedulers, at two levels of load on Philly and as recorded on PAI.
(
  pai pai
  pai pai-estimate-error --scheduler drf-topo-backfill --estimate-sigma 1
  pai pai-no-reservation --scheduler drf-topo --no-reservation
  pai pai-window64 --scheduler drf-topo-backfill --window 64
  pai pai-reserve-after-12h --scheduler drf-topo-backfill --reserve-after 12h
  pai pai-checkpoints --scheduler drf-topo-backfill-preempt,fair --checkpoint 1h --restart-cost 5m
) &
philly philly-load80 --load 0.8
philly philly-load95 --load 0.95

# What each setting is worth.
philly philly-load95-no-aging --load 0.95 --scheduler drf --aging 0
philly philly-load95-no-reservation --load 0.95 --scheduler drf-topo --no-reservation
philly philly-load80-spread20 --load 0.8 --scheduler drf,drf-topo --spread-penalty 0.2

# Preemption: restart from scratch, resume from hourly checkpoints, choose
# cheap victims, and cap what a victim may lose.
preempt=(--load 0.95 --scheduler drf-topo-backfill-preempt)
hourly=(--checkpoint 1h --restart-cost 5m)
philly philly-load95-checkpoints --load 0.95 --scheduler drf-topo-backfill-preempt,fair "${hourly[@]}"
philly philly-load95-checkpoints-cheapest "${preempt[@]}" "${hourly[@]}" --victims cheapest
philly philly-load95-max-loss "${preempt[@]}" --victims cheapest --max-loss 1h

# Waiting for a better placement, when a split job runs 20% longer.
for load in 80 95; do
  for wait in 0s 10m 1h 4h; do
    philly "philly-load$load-split20-wait-$wait" --load "0.$load" --scheduler drf-topo-backfill \
      --reserve-after 12h --spread-penalty 0.2 --placement-wait "$wait"
  done
done

# Node failures: a mean of 1,000 or 200 hours between failures of one node,
# four hours to repair.
for mtbf in 1000h 200h; do
  philly "philly-load80-failures-$mtbf" --load 0.8 --scheduler fifo,drf-topo-backfill,fair --node-mtbf "$mtbf"
  philly "philly-load80-failures-$mtbf-checkpoints" --load 0.8 --scheduler fifo,drf-topo-backfill,fair --node-mtbf "$mtbf" "${hourly[@]}"
done

# Idle GPUs: detect only, reclaim from teams over quota, reclaim from anyone.
for policy in none over-quota backlog; do
  philly "philly-load95-idle-$policy" --load 0.95 --scheduler drf-topo-backfill --idle --reclaim "$policy"
done
philly philly-load95-idle-fair --load 0.95 --scheduler fair --idle --reclaim backlog "${hourly[@]}"
wait $!
