# Runs on GPU machines

Two parts of this project meet real GPUs: the idle watcher, which reads a DCGM
exporter, and the scheduler, which hands out `nvidia.com/gpu`. Each script below
checks one of them and writes one file to `results/`. Run them in this order.

| | Command | Hardware | Time | Writes | Row it fills |
|---|---|---|---|---|---|
| 1 | `bash scripts/idle-live.sh` | One machine with an NVIDIA GPU that DCGM supports | 10 min | `results/live-idle.json` | Idle watcher on a live exporter |
| 2 | `IMAGE=registry/gpusched:v1 bash k8s/scripts/gpu-cluster.sh` | A Kubernetes 1.35 cluster with at least one GPU node | 10 min | `results/gpu-cluster.json` | Scheduler on GPU nodes |

## 1. Idle watcher on a live exporter

Needs the NVIDIA driver, Docker with the
[NVIDIA Container Toolkit](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html),
Go 1.25 and curl. Check first that containers see the GPU:

```bash
docker run --rm --gpus all nvcr.io/nvidia/k8s/cuda-sample:nbody nvidia-smi
```

The script starts `dcgm-exporter`, keeps the GPU busy with the CUDA n-body sample for
four minutes, stops it, and waits until the watcher lists the GPU as idle.

- `false_alarms` should be 0: the GPU was never listed while it worked.
- `listed_after_s` should be close to `window_s`, two minutes.

`GPU=1` picks another GPU, `PORT=9401` another port if an exporter runs already.

On a cluster, point the watcher at the exporters the GPU Operator installs. It then
names the pod that holds each idle GPU:

```bash
kubectl -n gpu-operator port-forward ds/nvidia-dcgm-exporter 9400:9400
go run ./cmd/gpusched idle --url http://localhost:9400/metrics --window 30m
```

## 2. Scheduler on GPU nodes

Needs kubectl with admin rights on the cluster, the NVIDIA device plugin or GPU
Operator, Docker, Python 3, and a registry both sides can reach. The scheduler is
installed next to the default one and only places pods that ask for it.

The script sends 20 CUDA jobs of two teams through the scheduler and waits for all of
them. `succeeded` should equal `jobs`. To remove everything again:

```bash
kubectl delete -f k8s/deploy/scheduler.yaml
kubectl -n kube-system delete configmap gpusched-config
kubectl delete namespace a b
```
