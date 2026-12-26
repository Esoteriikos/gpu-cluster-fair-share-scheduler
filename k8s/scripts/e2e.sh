#!/usr/bin/env bash
# Makes a kind cluster with four workers and runs the end-to-end tests on it.
# Needs docker, kind, kubectl and Go. KEEP=1 leaves the cluster running.
set -euo pipefail
cd "$(dirname "$0")/.."
KIND_IMAGE=${KIND_IMAGE:-kindest/node:v1.35.8@sha256:07b2536e30b803ed61d1677a79df6115f798ce64c80f9e22f6ed45afd09323c0}
kind create cluster --name gpusched-e2e --image "$KIND_IMAGE" --config e2e/kind.yaml --wait 180s
[ -n "${KEEP:-}" ] || trap 'kind delete cluster --name gpusched-e2e' EXIT
kubectl config use-context kind-gpusched-e2e
for n in $(kubectl get nodes -o name -l '!node-role.kubernetes.io/control-plane'); do
  # The kubelet of a GPU node gets this from the NVIDIA device plugin.
  kubectl patch "$n" --subresource=status --type=merge -p '{"status":{"capacity":{"nvidia.com/gpu":"4"},"allocatable":{"nvidia.com/gpu":"4"}}}'
done
kubectl create namespace a
kubectl create namespace b
docker build -q -t gpusched:local -f Dockerfile ..
kind load docker-image gpusched:local --name gpusched-e2e
kubectl apply -f e2e/scheduler-config.yaml -f deploy/scheduler.yaml
kubectl -n kube-system rollout status deploy/gpusched --timeout 120s
go test -tags e2e -count=1 -v ./e2e || { kubectl -n kube-system logs deploy/gpusched --tail 80; exit 1; }
