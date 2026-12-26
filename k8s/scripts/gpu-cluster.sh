#!/usr/bin/env bash
# Runs the scheduler on a Kubernetes cluster with NVIDIA GPUs: installs it next
# to the default scheduler, sends CUDA jobs through it, and writes
# results/gpu-cluster.json with how many ran and how long they took to start.
# Needs kubectl set to the cluster, the NVIDIA device plugin or GPU Operator on
# it, and IMAGE, a registry address this machine can push to and the cluster
# can pull from. Takes about ten minutes.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${IMAGE:?set IMAGE to a registry address, for example registry.example.com/gpusched:v1}"
JOBS=${JOBS:-20}
CUDA=${CUDA:-nvcr.io/nvidia/k8s/cuda-sample:vectoradd-cuda12.5.0}
gpus=$(kubectl get nodes -o jsonpath='{range .items[*]}{.status.allocatable.nvidia\.com/gpu}{"\n"}{end}' | awk '{s += $1} END {print s + 0}')
[ "$gpus" -gt 0 ] || { echo "no node advertises nvidia.com/gpu" >&2; exit 1; }
docker build -t "$IMAGE" -f Dockerfile ..
docker push "$IMAGE"
sed "s/quota: 8/quota: $(((gpus + 1) / 2))/; s/timeScale: 60/timeScale: 1/" e2e/scheduler-config.yaml | kubectl apply -f -
sed "s#image: gpusched:local#image: $IMAGE#" deploy/scheduler.yaml | kubectl apply -f -
kubectl -n kube-system rollout status deploy/gpusched --timeout 180s
for ns in a b; do kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f -; done
for i in $(seq "$JOBS"); do
  ns=$([ $((i % 2)) = 0 ] && echo a || echo b)
  cat << POD
---
apiVersion: v1
kind: Pod
metadata: {name: cuda-$i, namespace: $ns, labels: {gpusched/job: cuda-$i, gpusched/check: "true"}, annotations: {gpusched/estimate: 5m}}
spec:
  schedulerName: gpusched
  restartPolicy: Never
  tolerations: [{key: nvidia.com/gpu, operator: Exists}]
  containers: [{name: main, image: "$CUDA", resources: {limits: {nvidia.com/gpu: 1}}}]
POD
done | kubectl apply -f -
for ns in a b; do kubectl -n "$ns" wait pod -l gpusched/check=true --for=jsonpath='{.status.phase}'=Succeeded --timeout 600s; done
mkdir -p ../results
kubectl get pods -A -l gpusched/check=true -o json | python3 -c '
import json, sys, datetime as d
t = lambda s: d.datetime.fromisoformat(s.replace("Z", "+00:00"))
pods = json.load(sys.stdin)["items"]
waits = sorted((t(next(c for c in p["status"]["conditions"] if c["type"] == "PodScheduled")["lastTransitionTime"]) - t(p["metadata"]["creationTimestamp"])).total_seconds() for p in pods)
ok = sum(p["status"]["phase"] == "Succeeded" for p in pods)
print(json.dumps({"gpus": int(sys.argv[1]), "jobs": len(pods), "succeeded": ok, "longest_wait_s": waits[-1], "commit": sys.argv[2]}))
' "$gpus" "$(git rev-parse --short HEAD)" | tee ../results/gpu-cluster.json
kubectl delete pods -A -l gpusched/check=true
