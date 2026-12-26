# The scheduler on Kubernetes

The plugin runs in its own `kube-scheduler` next to the default one. Only pods that ask
for it by name are placed by it. It is built against Kubernetes 1.35.

## Install

```bash
docker build -t registry.example.com/gpusched:v1 -f k8s/Dockerfile .
docker push registry.example.com/gpusched:v1
```

Set the image in `k8s/deploy/scheduler.yaml` and your teams in
`k8s/deploy/config.example.yaml`, then:

```bash
kubectl apply -f k8s/deploy/config.example.yaml -f k8s/deploy/scheduler.yaml
```

## Submit a job

A job of two pods with eight GPUs each. Neither starts before both can.

```yaml
apiVersion: batch/v1
kind: Job
metadata: {name: train, namespace: research}
spec:
  parallelism: 2
  completions: 2
  template:
    metadata:
      labels: {gpusched/job: train}
      annotations: {gpusched/pods: "2", gpusched/estimate: 12h}
    spec:
      schedulerName: gpusched
      restartPolicy: Never
      containers:
      - name: main
        image: registry.example.com/train:v1
        resources: {limits: {nvidia.com/gpu: 8}}
```

| On the pod | Meaning | Without it |
|---|---|---|
| label `gpusched/job` | The job it belongs to, within the namespace | The pod is a job of its own |
| annotation `gpusched/pods` | Number of pods the job needs before any starts | 1 |
| annotation `gpusched/estimate` | Expected run time, such as `90m` | `defaultEstimateSeconds`, one day |
| annotation `gpusched/saved-at` | When the job last wrote a checkpoint (RFC 3339). Keep it up to date and the job is only stopped shortly after one | All work since the start counts as lost |
| annotation `gpusched/queued-since` | Keeps the place in the queue when pods are made again | Age of the pods |
| annotation `gpusched/preemptions` | How often the job was stopped; at two it is left alone | 0 |
| node selector `nvidia.com/gpu.product` | GPU type | Any type |

All pods of a job ask for the same number of GPUs.

## Settings

Arguments of the plugin, in the scheduler's configuration:

| Argument | Meaning | Default |
|---|---|---|
| `teams` | Namespaces with `name`, `quota` in GPUs, `weight`, and optionally `borrow_cap` | A namespace that is not listed runs on what others leave |
| `policy` | A policy of `gpusched simulate`, so what was replayed is what runs | `fair` |
| `rackLabel` | Node label that names the rack | `gpusched/rack` |
| `defaultEstimateSeconds` | Run time assumed for jobs without an estimate | 86400 |
| `restartCostSeconds` | What resuming costs a stopped job | 0 |
| `bindTimeoutSeconds` | How long the pods of a started job may take to bind before it is planned again | 60 |
| `timeScale` | Policy seconds per second, to replay a trace faster than it was recorded | 1 |

## How it works

Every change in the cluster starts a planning round. The plugin turns nodes and pods into
the state the policy knows from the replays, lets it decide, and acts on the result:

1. `PreEnqueue` holds each pod back until the policy starts its job.
2. If jobs have to stop for it, their pods are deleted, and the new pods wait until the
   GPUs are free.
3. `PreFilter` allows only the node the policy chose. The other scheduler checks still run.
4. `Permit` keeps every pod from binding until all pods of the job have a node. If one
   cannot bind, the whole job goes back to the queue.

The state is built from the API server each time, so a restart of the scheduler loses
nothing.

## Test it

`k8s/scripts/e2e.sh` makes a kind cluster with four workers and checks that the pods of a
job start together, that a team gets its quota back from the job that just saved its
work, and that a killed scheduler and a dead worker do no lasting damage. It needs Docker,
kind, kubectl and Go, and takes about six minutes.

To compare schedulers on a day of the Philly trace:

```bash
cd k8s
go run ./cmd/replay setup
scripts/cluster.sh plugin        # or default, or kueue
go run ./cmd/replay run --mode plugin
kind delete cluster --name gpusched
```
