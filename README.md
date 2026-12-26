# gpu-cluster-fair-share-scheduler

A scheduler for shared GPU clusters that gives each team its fair share, keeps
GPUs busy and finds the ones nobody is using. It answers one question: how
should jobs be queued and placed so that teams share a cluster fairly and wait as
little as possible?

Measured by replaying public traces of real clusters:

- **Short queues.** On Microsoft's Philly trace at 80% demand (1,962 GPUs, 80,436
  jobs), 95% of jobs start within 29 min. With a fixed quota per team it is
  35.2 h.
- **Large jobs get their turn.** On the Alibaba PAI trace (6,742 GPUs, 148,286 jobs)
  the longest wait of a job bigger than one node drops from 154 hours to 18.
- **Idle GPUs go back to work.** On Philly at 95% demand (1,650 GPUs), finding and
  reclaiming idle GPUs recovers 138,836 GPU-hours in seven weeks.
- **Nodes can fail.** On Philly at 80% demand with 2,502 node failures in seven
  weeks and hourly checkpoints, 95% of jobs still start within 55 min.

A policy change can be tried on two months of real jobs in under a minute.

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

**What single pieces add**

| Piece | Workload | Measure | Without | With |
|---|---|---|--:|--:|
| Reclaiming idle GPUs | Philly, 95% of 1,650 GPUs | Wait p95 | 25.3 h | 9.9 h |
| Waiting up to 4 hours for a better place | Philly, 80% of 1,962 GPUs, split jobs 20% slower | Wait p95 | 58 min | 36 min |
| Stopping the cheapest jobs, none for more than an hour's work | Philly, 95% of 1,650 GPUs | GPU-hours lost | 113,276 | 4,947 |
| Reserving only after 12 hours | PAI, 6,742 GPUs | Wait p95 | 2.4 h | 32 min |

[docs/writeup.md](docs/writeup.md) has every policy, every table and how the replays are set
up.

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
