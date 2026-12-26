# gpu-cluster-fair-share-scheduler

A scheduler for shared GPU clusters that gives each team its fair share, keeps
GPUs busy and finds the ones nobody is using. It answers one question: how
should jobs be queued and placed so that teams share a cluster fairly and wait as
little as possible?

Measured by replaying public traces of real clusters:

- **Short queues.** On Microsoft's Philly trace at 80% demand (1,962 GPUs, 80,436
  jobs), 95% of jobs start within 29 min. With a fixed quota per team it is
  35.2 h.
- **Ahead on Kubernetes too.** On a kind cluster replaying one day of Philly (1,720 jobs,
  356 GPUs), 95% of jobs start within 12.4 h. With Kueue v0.21.2 it is 17.7 h in the
  better of two runs, with the default scheduler and quotas 33.5 h.
- **Large jobs get their turn.** On the Alibaba PAI trace (6,742 GPUs, 148,286 jobs)
  the longest wait of a job bigger than one node drops from 154 hours to 18.
- **Idle GPUs go back to work.** On Philly at 95% demand (1,650 GPUs), finding and
  reclaiming idle GPUs recovers 138,836 GPU-hours in seven weeks.
- **Fast.** On 3,000 nodes it binds 252 pods a second.
- **Nodes can fail.** On Philly at 80% demand with 2,502 node failures in seven
  weeks and hourly checkpoints, 95% of jobs still start within 55 min.

It runs as a Kubernetes scheduler plugin. The replays use the same policy code, so a
change can be tried on seven weeks of real jobs in under a minute.

## See it

![A recording of the replay page. On the left, under quotas, roughly 150 to 570 jobs wait while GPUs are free. On the right, at the same moments, this scheduler has none waiting. At the end one job is opened: it waited 13.2 hours on the left and started at once on the right.](docs/replay.gif)

*Simulator replay of Microsoft's Philly trace at 80% demand on 1,962 GPUs: trace day 62,
midnight to midnight, quotas on the left and this scheduler on the right. Of the 49 days
replayed, it is the one with the median difference in jobs waiting. The job opened at the
end has the median wait of the 794 that had to wait under quotas that day.*

```bash
go run ./cmd/gpusched ui
```

Open <http://127.0.0.1:8080/#t=1728000> for the same day. Look at the number of jobs waiting
on each side, and at the free GPUs (small dots) next to a long queue on the left. The page
is optional and part of the binary; `--trace`, `--cluster` and `--scheduler` choose what it
compares.

## Quickstart

Needs Go 1.25 or later. The traces are in the repository.

```bash
git clone https://github.com/Esoteriikos/gpu-cluster-fair-share-scheduler
cd gpu-cluster-fair-share-scheduler
go run ./cmd/gpusched simulate --quiet \
  --trace traces/philly-jobs.csv.gz --cluster traces/philly-cluster.json \
  --from-day 42 --days 49 --load 0.8
```

It replays 80,436 jobs through every policy and prints one row for each: queue
wait, fairness, starvation, GPUs in use and work lost. Add `--scheduler fair` for
one policy, or leave out `--quiet` for the wait of each team.

### On Kubernetes

The same policy runs as a scheduler plugin, next to the cluster's own scheduler. A pod
chooses it by name:

```yaml
metadata:
  labels: {gpusched/job: train}
  annotations: {gpusched/pods: "2", gpusched/estimate: 12h}
spec:
  schedulerName: gpusched
```

[docs/kubernetes.md](docs/kubernetes.md) shows how to install it. To try it on a kind
cluster with Docker, kind, kubectl and Go, about six minutes:

```bash
k8s/scripts/e2e.sh
```

### Idle GPUs

To find GPUs on a live cluster that a pod holds but does not use, point `idle` at the
nodes' [DCGM exporters](https://github.com/NVIDIA/dcgm-exporter):

```bash
go run ./cmd/gpusched idle --url http://NODE:9400/metrics --window 30m
```

## Results

Produced by `bash scripts/results.sh` at commit `b7cef04`, Go 1.25, on a GitHub Actions
`ubuntu-latest` runner (4 vCPU). `gpusched report "results/*.json"` prints the full tables.
The traces record no quotas, so each team's is its share of the GPU time demanded over the
period. Philly had 2,490 GPUs; nodes are removed until demand is 80% or 95% of the rest.

**Philly, demand at 80% of 1,962 GPUs** (`results/philly-load80.json`)

| Policy | Wait p50 | Wait p95 | GPUs held |
|---|--:|--:|--:|
| Quotas, submission order | 63 min | 35.2 h | 72.9% |
| This scheduler (`fair`) | 0 min | 29 min | 74.6% |

**Philly, demand at 95% of 1,650 GPUs** (`results/philly-load95.json`)

| Policy | Wait p50 | Wait p95 | Longest large-job wait | GPUs held |
|---|--:|--:|--:|--:|
| Quotas, submission order | 10.2 h | 95.2 h | 1096.0 h | 81.2% |
| This scheduler (`fair`) | 2.2 h | 25.7 h | 31.6 h | 88.4% |

**Alibaba PAI, two weeks on 6,742 GPUs** (`results/pai.json`)

| Policy | Wait p95 | Longest large-job wait | Starved | GPUs held |
|---|--:|--:|--:|--:|
| Quotas, submission order | 91 min | 154.2 h | 730 | 56.0% |
| This scheduler (`fair`) | 55 min | 18.2 h | 452 | 56.5% |

**On Kubernetes: 1,720 jobs of one day of Philly (day 64) on 356 GPUs in 79 nodes**
(`results/kind/`)

| Scheduler | Wait p50 | Wait p95 | Mean wait | GPUs held |
|---|--:|--:|--:|--:|
| Default scheduler, `ResourceQuota` per team | 7.5 h | 33.5 h | 11.4 h | 66.9% |
| Kueue v0.21.2, fair sharing, reclaim, topology-aware | 9 min | 17.7 h | 5.6 h | 78.8% |
| This scheduler (`fair`) | 1 min | 12.4 h | 2.9 h | 89.0% |

Kubernetes v1.35.8, kind v0.33.0, GitHub Actions `ubuntu-latest` (4 vCPU), KWOK nodes, the
trace played 120 times faster than it was recorded. Kueue and the plugin also ran at half
that speed; for Kueue, the row is the better of the two runs. The plugin is given each
job's run time, which Kueue does not use to order jobs. Command: `gh workflow run
kind.yml`, or the four commands at the end of [docs/kubernetes.md](docs/kubernetes.md).

**Speed: a burst of one-GPU pods** (`results/load/`, `gh workflow run load.yml`)

| Nodes | Pods | Pods per job | Without the plugin | With it |
|--:|--:|--:|--:|--:|
| 1,000 | 4,000 | 4 | 161 pods/s | 230 pods/s |
| 1,000 | 5,000 | 1 | 207 pods/s | 371 pods/s |
| 3,000 | 10,000 | 1 | 98 pods/s | 252 pods/s |

Same scheduler binary, client limits and hardware in both columns.

**What single pieces add**

| Piece | Workload | Measure | Without | With |
|---|---|---|--:|--:|
| Reclaiming idle GPUs | Philly, 95% of 1,650 GPUs | Wait p95 | 25.3 h | 9.9 h |
| Waiting up to 4 hours for a better place | Philly, 80% of 1,962 GPUs, split jobs 20% slower | Wait p95 | 58 min | 36 min |
| Stopping the cheapest jobs, none for more than an hour's work | Philly, 95% of 1,650 GPUs | GPU-hours lost | 113,276 | 4,947 |
| Reserving only after 12 hours | PAI, 6,742 GPUs | Wait p95 | 2.4 h | 32 min |

[docs/writeup.md](docs/writeup.md) has every policy, every table and how the replays are set
up. [docs/gpu-runbook.md](docs/gpu-runbook.md) lists the commands for a
machine or cluster with GPUs.

## Design

The hard part is doing three things at once: keep large all-or-nothing jobs from
waiting for ever, keep the GPUs around them busy, and give a team its share back
without throwing work away.

- **Order.** The next job comes from the team with the smallest weighted dominant
  share. Waiting raises a job's rank.
- **Reservation.** A blocked job that has waited half a day gets a place kept for it.
  Later jobs may still start if they should finish in time.
- **Placement.** One node, one NVLink domain, tightest fit; larger jobs go to the rack
  that needs fewest nodes. A job waits a limited time for a node to free up rather
  than be split.
- **Preemption.** A team below its quota can take GPUs back from teams above theirs.
  The jobs that lose least since their last checkpoint go first, and none may lose
  more than an hour of work.
- **Idle GPUs.** The detector reads `DCGM_FI_DEV_GPU_UTIL` in the exporter's own format.
  Replays and the live command share it.

Choices rejected: hard quotas, which leave GPUs free while jobs wait; a reservation
for every blocked job, which makes everyone behind it wait; and stopping the youngest
job first, which ignores how much work it loses.

## Licence

The code is under the MIT licence. The traces are derived from
[Microsoft's](https://github.com/msr-fiddle/philly-traces) and
[Alibaba's](https://github.com/alibaba/clusterdata/tree/master/cluster-trace-gpu-v2020)
published ones, both under CC BY 4.0; [traces/README.md](traces/README.md) lists the
papers to cite and what was changed.

## Also known as

GPU Queue Lab, GPU Placement Replay.
