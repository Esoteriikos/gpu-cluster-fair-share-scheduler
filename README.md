# gpu-cluster-fair-share-scheduler

A scheduler for shared GPU clusters, and a simulator that replays public traces
through it, to answer one question: how should jobs be queued and placed so that
teams get their fair share, nobody starves, and idle GPUs are found and given
back?

## Quickstart

Needs Go 1.25 or later. The traces are in the repository.

```bash
git clone https://github.com/Esoteriikos/gpu-cluster-fair-share-scheduler
cd gpu-cluster-fair-share-scheduler
go run ./cmd/gpusched simulate --quiet \
  --trace traces/philly-jobs.csv.gz --cluster traces/philly-cluster.json \
  --from-day 42 --days 49 --load 0.8
```

This replays 80,436 jobs from Microsoft's Philly clusters through five
schedulers and prints:

```
scheduler                   wait p50  wait p95  large p95  delay p95  fair sd   jain starve   alloc  useful   split  preempt  lost h
fifo                           62.6m   2112.8m   19087.9m    2112.8m    0.233  0.920   1408   72.9%   72.9%       1        0       0
drf                             0.0m     41.6m       0.0m      41.6m    0.223  0.928      0   74.6%   74.6%     657        0       0
drf-topo                        0.0m     41.6m       0.0m      41.6m    0.223  0.928      0   74.6%   74.6%     705        0       0
drf-topo-backfill               0.0m     40.7m       0.0m      40.7m    0.229  0.925      0   74.6%   74.6%     738        0       0
drf-topo-backfill-preempt       0.0m     36.7m       0.0m      39.8m    0.188  0.972      0   74.7%   74.6%     910     1247    1870

80436 jobs on 1962 GPUs over 58.4 days.
wait: submit to first start; large: jobs bigger than one node. delay: all time lost, including reruns after preemption.
fair sd: spread of weighted dominant shares among teams with a backlog, 0 is even.
alloc/useful: GPU time held, and held by runs that were not thrown away. split: one-node jobs placed on several.
```

Leave out `--quiet` for the wait of each team.

To watch a live cluster for GPUs that a pod holds but does not use, point `idle`
at its [DCGM exporters](https://github.com/NVIDIA/dcgm-exporter):

```bash
go run ./cmd/gpusched idle --url http://NODE:9400/metrics --window 30m
```

## Results

Each table replays a public trace through the baseline (`fifo`) and four versions
of this scheduler, each adding one piece. All numbers come from files in
`results/`, written by `bash scripts/results.sh` at commit `9521238` with Go 1.25.3 on
a 14-thread Windows 11 laptop. The hardware affects only how long a replay takes.
`go run ./cmd/gpusched report "results/*.json"` prints these tables.

*Wait* is submit to first start. *Large-job wait max* is the longest wait of any
job bigger than one node. *Starved* counts jobs that waited over 4 hours and over twice their length
while their team was below quota. *Share spread* is how uneven the teams' shares
are while they queue (0 is even). *Useful* is GPU time held by runs that
preemption did not throw away.

### Philly, demand at 80% of capacity

`results/philly-load80.json`: 80,436 jobs, 13 teams, 1,962 GPUs.

| Scheduler | Wait p50 | Wait p95 | Large-job wait max | Starved | Share spread | GPUs held | Useful | GPU-hours lost |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| `fifo` | 63 min | 35.2 h | 1096.0 h | 1408 | 0.233 | 72.9% | 72.9% | 0 |
| `drf` | 0 min | 42 min | 39 min | 0 | 0.223 | 74.6% | 74.6% | 0 |
| `drf-topo` | 0 min | 42 min | 39 min | 0 | 0.223 | 74.6% | 74.6% | 0 |
| `drf-topo-backfill` | 0 min | 41 min | 39 min | 0 | 0.229 | 74.6% | 74.6% | 0 |
| `drf-topo-backfill-preempt` | 0 min | 37 min | 33 min | 0 | 0.188 | 74.7% | 74.6% | 1870 |

### Philly, demand at 95% of capacity

`results/philly-load95.json` and `philly-load95-no-reservation.json`: the same jobs
on 1,650 GPUs. The last row lets any job that fits pass a blocked one.

| Scheduler | Wait p50 | Wait p95 | Large-job wait max | Starved | Share spread | GPUs held | Useful | GPU-hours lost |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| `fifo` | 10.2 h | 95.2 h | 1096.0 h | 2681 | 0.206 | 81.2% | 81.2% | 0 |
| `drf` | 3.2 h | 26.2 h | 33.7 h | 16067 | 0.280 | 88.4% | 88.4% | 0 |
| `drf-topo` | 3.2 h | 26.2 h | 33.7 h | 16067 | 0.280 | 88.4% | 88.4% | 0 |
| `drf-topo-backfill` | 95 min | 25.3 h | 26.5 h | 14671 | 0.283 | 88.4% | 88.4% | 0 |
| `drf-topo-backfill-preempt` | 26.6 h | 79.1 h | 97.3 h | 20813 | 0.367 | 89.8% | 83.9% | 113276 |
| `drf-topo-no-reservation` | 22 min | 6.0 h | 212.5 h | 1628 | 0.382 | 88.4% | 88.4% | 0 |

### Alibaba PAI, on its recorded cluster

`results/pai.json` and `pai-no-reservation.json`: 148,286 jobs, 13 teams, 6,742 GPUs of five types.

| Scheduler | Wait p50 | Wait p95 | Large-job wait max | Starved | Share spread | GPUs held | Useful | GPU-hours lost |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| `fifo` | 0 min | 91 min | 154.2 h | 730 | 0.163 | 56.0% | 56.0% | 0 |
| `drf` | 0 min | 5.7 h | 15.6 h | 9912 | 0.160 | 56.3% | 56.3% | 0 |
| `drf-topo` | 0 min | 5.7 h | 15.6 h | 9912 | 0.160 | 56.3% | 56.3% | 0 |
| `drf-topo-backfill` | 0 min | 2.4 h | 14.7 h | 2836 | 0.191 | 56.4% | 56.4% | 0 |
| `drf-topo-backfill-preempt` | 0 min | 7.7 h | 16.9 h | 12454 | 0.174 | 57.2% | 55.8% | 32188 |
| `drf-topo-no-reservation` | 0 min | 12 min | 87.4 h | 170 | 0.249 | 56.4% | 56.4% | 0 |

### Taking back idle GPUs

`results/philly-load95-idle-*.json`: Philly at 95%, `drf-topo-backfill`. Idle
stretches are the ones recorded in the trace, where the utilisation of every GPU
was logged each minute.

| Policy | Wait p50 | Wait p95 | Large-job wait max | Idle GPU-hours | Recovered | Reclaims (false) |
|---|--:|--:|--:|--:|--:|--:|
| Detect only | 95 min | 25.3 h | 26.5 h | 226725 | 0 | 0 (0) |
| Reclaim from teams over quota | 0 min | 10.6 h | 14.7 h | 144565 | 82102 | 12123 (3781) |
| Reclaim from anyone | 0 min | 9.9 h | 13.2 h | 122342 | 104312 | 13821 (4067) |

### What the numbers say

- **Hard quotas cause most of the waiting on Philly.** Letting teams borrow idle
  GPUs cuts p95 wait from 35 hours to 42 minutes at 80% demand, and more of the
  cluster is in use.
- **A reservation protects large jobs, and everyone else pays for it.** At 95% on
  Philly it cuts the longest large-job wait from 213 hours to 27, but raises p95 wait
  from 6 hours to 25. On PAI the longest wait falls from 87 hours to 15, and p95
  rises from 12 minutes to 2.4 hours. That is longer than the baseline's 91 minutes.
- **Taking back idle GPUs is worth more than any other addition.** It more than halves
  p95 wait at 95% demand. About three reclaims in ten hit a job that was within
  ten minutes of resuming.
- **Preemption without checkpoints does harm.** At 95% it throws away 113,276
  GPU-hours, and both p50 and p95 waits go up.
- **Fair ordering does not keep every quota.** At 95% on Philly, 14,671 jobs starve below
  their team's quota with a reservation, against 2,681 under hard quotas. Borrowed GPUs
  come back only when jobs end.
- **Topology-aware placement does not shorten waits, but it places better.** On PAI, jobs
  spanning racks fall from 19,426 to 8,541, and jobs straddling two NVLink domains from
  3,216 to 314.

`results/` also has runs without aging, with a slowdown for split jobs, with
wrong duration estimates, and with a shorter look-ahead.

## Design

The hard part is doing three things at once. Fair ordering with all-or-nothing
jobs leaves GPUs free behind a large job that does not fit yet. Filling that gap
with small jobs can hold the large one back for ever. Taking GPUs back for a team
below its share throws work away.

- **Order.** The next job comes from the team with the smallest weighted dominant
  share. Each hour of waiting raises a job's rank, so no team can be passed over
  for ever.
- **Reservation.** When the first job does not fit, the scheduler works out from
  estimated durations when it will. A later job may start only if it should finish
  by then, or leaves enough GPUs. This is on by default, because without it nothing
  limits a large job's wait. `--no-reservation` turns it off.
- **Placement.** One node, inside one NVLink domain, with the tightest fit. Larger
  jobs go to the rack that needs the fewest nodes.
- **Preemption.** Only for a team below its quota, only from teams above theirs,
  never in a job's first ten minutes, at most twice per job.
- **Idle GPUs.** The detector reads `DCGM_FI_DEV_GPU_UTIL` in the exporter's own
  format. The simulator and the `idle` command share it.

Choices rejected:

- *Hard quotas*, which leave GPUs free while jobs wait. They stay as the baseline.
- *Strict order, where nothing passes a blocked job.* On PAI, a job waiting for one
  GPU type then holds up jobs that need another.
- *Counting an overdue job as about to finish.* It showed GPUs that were not free,
  and small jobs kept passing the reserved one.
- *A baseline that stops at the first blocked job.* Kubernetes moves on to the next
  pod, so the baseline does too.

`PLAN.md` compares the policies with Kueue and Volcano and records each decision.

## Limits

- These are replays, not runs on a cluster. Start-up time, failures and users
  reacting to the queue are not modelled.
- Quotas are not in the traces. They are set from each team's demand over the
  period, which favours the baseline.
- The Philly cluster is reduced to reach 80% and 95% demand. On all 2,490 GPUs only
  the baseline makes jobs wait.
- Durations are known exactly unless `--estimate-sigma` adds an error.
- NVLink domains and racks are assumed, because the traces do not record them.
- PAI's fractional GPU requests are rounded up to whole GPUs, which overstates demand.
- A reclaimed job is assumed to pause and resume at no cost. A preempted job
  starts that run again.
- Placement checks GPUs only. CPU and memory count towards a team's share but do
  not stop a job from fitting.
- `idle` reports GPUs and does not take them back. It reads whole-GPU utilisation,
  so it does not see MIG slices.

## Data

The traces are from [Microsoft](https://github.com/msr-fiddle/philly-traces) and
[Alibaba](https://github.com/alibaba/clusterdata/tree/master/cluster-trace-gpu-v2020),
both under CC BY 4.0. `traces/README.md` lists the papers to cite and what was
changed. The code is under the MIT licence.

## Also known as

GPU Queue Lab, GPU Placement Replay.
