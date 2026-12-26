#!/usr/bin/env bash
# Runs the idle watcher against a real DCGM exporter on this machine: the GPU
# works for BUSY seconds, then does nothing. Writes results/live-idle.json with
# how long the watcher took to list the idle GPU and whether it ever listed it
# while it was working. Needs an NVIDIA GPU, Docker with the NVIDIA Container
# Toolkit, Go and curl. Takes about ten minutes.
set -euo pipefail
cd "$(dirname "$0")/.."
GPU=${GPU:-0}
BUSY=${BUSY:-240}
WINDOW=${WINDOW:-120}
PORT=${PORT:-9400}
EXPORTER=${EXPORTER:-nvcr.io/nvidia/k8s/dcgm-exporter:4.10.0}
LOAD=${LOAD:-nvcr.io/nvidia/k8s/cuda-sample:nbody}
url=http://localhost:$PORT/metrics
work=$(mktemp -d)
watcher=
cleanup() {
  [ -z "$watcher" ] || kill "$watcher" 2>/dev/null || true
  docker rm -f gpusched-exporter gpusched-load >/dev/null 2>&1 || true
}
trap cleanup EXIT

go build -o "$work/gpusched" ./cmd/gpusched
docker run -d --name gpusched-exporter --gpus all --cap-add SYS_ADMIN -e DCGM_EXPORTER_INTERVAL=1000 -p "$PORT:9400" "$EXPORTER" >/dev/null
for _ in $(seq 60); do curl -sf "$url" | grep -q "^DCGM_FI_DEV_GPU_UTIL{" && break; sleep 1; done
curl -sf "$url" | grep "^DCGM_FI_DEV_GPU_UTIL{"

docker run -d --name gpusched-load --gpus "device=$GPU" --entrypoint sh "$LOAD" -c 'while :; do /cuda-samples/nbody -benchmark -numbodies=512000 || exit 1; done' >/dev/null
sleep 20
[ "$(docker inspect -f '{{.State.Running}}' gpusched-load)" = true ] || { docker logs gpusched-load; exit 1; }
"$work/gpusched" idle --url "$url" --interval 5s --window "${WINDOW}s" --unallocated > "$work/watch.log" &
watcher=$!
# A line of the table for this GPU: host, index, utilisation.
listed() { awk -v g="$GPU" '$2 == g && $3 ~ /%$/ {n++} END {print n + 0}' "$work/watch.log"; }
sleep "$BUSY"
false_alarms=$(listed)
util=$(curl -sf "$url" | grep "^DCGM_FI_DEV_GPU_UTIL{gpu=\"$GPU\"" | awk '{print $NF}')
docker rm -f gpusched-load >/dev/null
t0=$(date +%s)
for _ in $(seq $((WINDOW + 120))); do [ "$(listed)" -gt "$false_alarms" ] && break; sleep 1; done
[ "$(listed)" -gt "$false_alarms" ] || { echo "the idle GPU was never listed" >&2; cat "$work/watch.log"; exit 1; }
delay=$(($(date +%s) - t0))
IFS=, read -r model driver <<< "$(nvidia-smi --id="$GPU" --query-gpu=name,driver_version --format=csv,noheader)"
mkdir -p results
printf '{"gpu": "%s", "driver": "%s", "exporter": "%s", "commit": "%s", "busy_s": %d, "util_while_busy_pct": %s, "false_alarms": %d, "window_s": %d, "listed_after_s": %d}\n' \
  "$model" "${driver# }" "$EXPORTER" "$(git rev-parse --short HEAD)" "$BUSY" "${util:-null}" "$false_alarms" "$WINDOW" "$delay" | tee results/live-idle.json
