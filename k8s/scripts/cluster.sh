#!/usr/bin/env bash
# Makes a kind cluster named gpusched for one of the three schedulers and
# prepares it from the manifests in k8s/gen.
#   scripts/cluster.sh default|kueue|plugin
# Needs docker, kind and kubectl. Run `go run ./cmd/replay setup` first.
set -euo pipefail
cd "$(dirname "$0")/.."
mode=$1
KIND_IMAGE=${KIND_IMAGE:-kindest/node:v1.35.8@sha256:07b2536e30b803ed61d1677a79df6115f798ce64c80f9e22f6ed45afd09323c0}
KUEUE=${KUEUE:-v0.21.2}
KWOK=${KWOK:-v0.8.0}

kind create cluster --name gpusched --image "$KIND_IMAGE" --wait 120s
kubectl config use-context kind-gpusched
kubectl apply -f "https://github.com/kubernetes-sigs/kwok/releases/download/$KWOK/kwok.yaml"
kubectl -n kube-system rollout status deploy/kwok-controller --timeout 120s
kubectl apply -f "https://github.com/kubernetes-sigs/kwok/releases/download/$KWOK/stage-fast.yaml"
kubectl apply -f gen/namespaces.yaml
kubectl create -f gen/nodes.yaml >/dev/null
kubectl wait --for=condition=Ready node --all --timeout 900s >/dev/null

case $mode in
default)
  kubectl apply -f gen/quotas.yaml ;;
kueue)
  curl -sfL "https://github.com/kubernetes-sigs/kueue/releases/download/$KUEUE/manifests.yaml" |
    sed 's/^    #fairSharing:/    fairSharing:/; s/^    #  preemptionStrategies:/      preemptionStrategies:/' > gen/kueue-install.yaml
  grep -q '^    fairSharing:' gen/kueue-install.yaml
  kubectl apply --server-side -f gen/kueue-install.yaml >/dev/null
  kubectl -n kueue-system rollout status deploy/kueue-controller-manager --timeout 300s
  for _ in $(seq 30); do kubectl apply -f gen/kueue.yaml && break; sleep 2; done
  kubectl wait clusterqueue --all --for=condition=Active --timeout 60s ;;
plugin)
  docker build -q -t gpusched:local -f Dockerfile ..
  kind load docker-image gpusched:local --name gpusched
  kubectl apply -f gen/scheduler-config.yaml -f deploy/scheduler.yaml
  kubectl -n kube-system rollout status deploy/gpusched --timeout 120s ;;
*)
  echo "unknown scheduler $mode" >&2; exit 2 ;;
esac
