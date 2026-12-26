# Write-up: sharing a GPU cluster fairly

## The question

How should a shared GPU cluster queue and place jobs so that teams get their
fair share, nobody starves, and GPUs that are allocated but idle are found and
given back?

Three things pull against each other:

- **Fairness across teams.** Demand is bursty. A team that was quiet all week
  submits forty 8-GPU jobs at once. A static quota either wastes its share while
  it is quiet or caps it when it is busy.
- **Placement.** A gang job wants all its GPUs at once, ideally on one node,
  else inside one NVLink domain, else inside one rack. Packing well keeps large
  jobs schedulable; packing badly strands free GPUs on half-empty nodes.
- **Queue wait.** Every fairness or packing rule that holds a job back adds
  wait. The scheduler has to earn each minute it makes someone wait.

The baseline is submission order with a hard quota per team and first-fit
placement: what Kubernetes gives with a `ResourceQuota` per namespace and the
default scheduler.

## The hard problem

Fair share across teams with bursty demand, together with topology-aware gang
placement, without long queue waits. Each piece is easy alone. Weighted
dominant resource fairness picks whose job goes next, but strict DRF ordering
with gang jobs blocks the head of the queue behind a 64-GPU job while 30 free
GPUs sit idle. Backfilling small jobs into that gap fixes utilisation but can
starve the big job forever unless the backfill respects a reservation.
Preemption gives a starved team its share back but each preemption throws away
work, so it has to be rate-limited. Topology-aware packing cuts fragmentation
but a strict "same node only" rule leaves jobs waiting when a looser placement
would have run them now.

On top of that, GPUs that are allocated are often not used: a notebook left
open, a job stuck on data loading, a hyperparameter sweep whose workers finished
early. Those GPUs count as busy for every rule above. Finding them from
utilisation samples and reclaiming them, without reclaiming a job that was
about to resume, is the second half of the problem.

## How this differs from Kueue and Volcano

Both are production Kubernetes schedulers. Their entries were checked against
their documentation on 2026-12-25; "not described" means those pages do not mention it.

| Piece | Kueue | Volcano | Here |
|---|---|---|---|
| Queue order | `StrictFIFO` or `BestEffortFIFO` per ClusterQueue; fair sharing by weighted use of borrowed quota | Queue weights (`proportion` or `capacity` plugin); `drf` plugin favours jobs holding less | Weighted dominant share across teams, plus aging so a long wait raises a job's rank |
| Quotas | `nominalQuota`, `borrowingLimit`, `lendingLimit` in a cohort | `guarantee`, `deserved`, `capability` | Guaranteed quota per team, borrowing up to an optional cap |
| Blocked job at the head | `BestEffortFIFO` lets newer workloads that fit go first | `backfill` action, for pods that state no resource requests | A later job may pass only if it should finish before the head's reservation, or leaves the head enough GPUs |
| Preemption | Within a ClusterQueue by priority, and to reclaim quota in a cohort | `preempt` and `reclaim` actions | A team below quota may take GPUs from teams above theirs, with a protected first ten minutes and a cap per job |
| Topology | Topology-aware scheduling (beta since v0.14), required or preferred level | `HyperNode` resource with hard and soft modes; `binpack` plugin | One node, then one NVLink domain on it, tightest fit; larger jobs in the rack that needs fewest nodes |
| Durations | `maximumExecutionTimeSeconds` stops a job that overruns; not described as an input to scheduling | Not described | Estimates drive the reservation |
| Allocated but idle GPUs | Not described | Not described | Detected from DCGM exporter metrics, with a reclaim policy whose effect is measured |
| Trying a policy on a trace | Not described | Not described | The simulator |

So the gap this project aims at is: reservations from estimated durations, a
check on whether an allocated GPU is doing anything, and a way to see what a
policy change would have cost before making it.

## Cluster model

- **Node**: id, GPU count, GPU type, NVLink domains (sets of GPU indices that
  share a fast link), rack. Capacity also has CPU cores and memory, so dominant
  resource fairness has more than one dimension.
- **Team**: name, guaranteed GPU quota, weight for fair share, borrow cap.
- **Job**: id, team, GPUs requested (all at once), GPU type, priority, estimated
  and actual duration, submit time, recorded idle stretches. CPU and memory
  default to a per-GPU ratio when the trace has none.

## Trace inputs

- **Microsoft Philly** (`msr-fiddle/philly-traces`, CC BY 4.0, ATC'19). 117,325
  jobs, August to December 2017, with the servers and GPU ids of every attempt
  and the utilisation of every GPU each minute. 109,891 jobs have usable times;
  they come from 15 virtual clusters, which become teams.
- **Alibaba PAI 2020** (`alibaba/clusterdata`, `cluster-trace-gpu-v2020`,
  CC BY 4.0, NSDI'22). 6,742 GPUs of five types. Two weeks are shipped (days 14
  to 28, 148,286 jobs). The twelve users with the most GPU demand are teams and
  the rest are folded into one, `other`.
- **Generator**: Poisson arrivals per team with bursts, log-normal durations, 1
  to 32 GPUs. Used by the tests to cover busy mixes the toy traces do not.

`gpusched convert` derives the shipped files in `traces/` from the published
ones; `traces/README.md` has the commands and the changes made.

## Simulator

Events: arrival, completion, and a one-minute tick. A scheduling round follows
every change, and every tick while jobs wait. Metrics:

- Queue wait (submit to first start), p50 and p95, per team, overall, and for
  jobs larger than one node.
- Delay: all time lost against running at once, including reruns after
  preemption. Wait alone would hide those.
- Share spread: time-averaged standard deviation of weighted dominant shares
  among teams with a backlog.
- Starvation events: a job waiting over 4 hours and over twice its estimate
  while its team is below quota.
- GPUs held, and useful GPUs, which leaves out runs that preemption threw away.
- Fragmentation: free GPUs on partly used nodes. Split jobs: jobs that fit on
  one node but were placed on several.

## Policies

1. `fifo`: the baseline. Submission order, hard quota per team, first node that fits.
   A job that cannot start is passed over, as Kubernetes does.
2. `drf`: smallest weighted dominant share first, less a little for every hour waited.
   Teams may borrow free GPUs.
3. `drf-topo`: prefers one node, one NVLink domain and one rack.
4. `drf-topo-backfill`: keeps a place for the first blocked job, worked out from
   estimated durations. Later jobs may start only if they should finish by then or
   leave it enough GPUs.
5. `drf-topo-backfill-preempt`: a team below its quota may stop jobs of teams above
   theirs, never in a job's first ten minutes and at most twice per job.
6. `fair`: all of it, with a limit on what each rule may cost. A place is kept only for
   a job that has waited 12 hours. A split placement is refused for at most 4 hours or
   a fifth of the job's run. The victims are the jobs that lose least since their last
   checkpoint, and none may lose more than an hour.

### Rejected

- *A baseline that stops at the first blocked job.* Kubernetes moves on to the next pod,
  so a stricter baseline would have been easy to beat for the wrong reason.
- *Counting an overdue job as about to finish.* It showed GPUs that were not free, and
  small jobs kept passing the reserved one.
- *Looking only 64 jobs past a blocked one.* On PAI, jobs waiting for one full GPU type
  hid the rest: p95 5.1 h instead of 2.4 h. The limit is 1,024.
- *Preempting only when the waiting job gains more GPU-hours than are lost.* It stopped
  nearly all harm without checkpoints, but with them it also blocked preemptions that
  gave teams their share back. A cap per victim works in both cases.
- *Queueing a reclaimed idle job at once.* It took its own GPUs back, and the hours
  "recovered" were not real. It now returns when its recorded idle stretch ends.

## Results

Produced by `bash scripts/results.sh` at commit `b7cef04`, Go 1.25, on a GitHub Actions
`ubuntu-latest` runner (4 vCPU).

How the replays are set up:

- **Quotas.** The traces record none. Each team's quota is its share of the GPU time
  demanded over the period replayed, and at least its largest job.
- **Cluster size.** Philly had 2,490 GPUs. Nodes are removed until mean demand is 80% or
  95% of what is left: 1,962 and 1,650 GPUs. PAI keeps its recorded 6,742.
- **Run times.** Estimates are exact unless a table says otherwise.
- **Hardware layout.** Nodes with 8 GPUs have two NVLink domains of four, and a rack has 16
  nodes. The traces do not record either.
- **Stopping and failing.** Checkpoint intervals, restart times, failure rates and repair
  times are chosen, not recorded, and given with each table. Writing a checkpoint is free.
- **Idle jobs.** A job whose idle GPUs are reclaimed keeps its progress and queues again
  when its recorded idle stretch ends.
- **PAI requests.** Parts of a GPU are rounded up to whole ones.

*Wait* is submit to first start. A *large* job needs more GPUs than one node has.
*Starved* counts jobs that waited over 4 hours and over twice their length while their
team was below quota. *Share spread* is how uneven the teams' shares are while they
queue; 0 is even. *Useful* is GPU time held by runs that were not thrown away.

### Philly, demand at 80% of capacity (1,962 GPUs, 80,436 jobs)

| Scheduler | Wait p50 | Wait p95 | Longest large-job wait | Starved | Share spread | GPUs held | Useful | Split jobs | Preempted | GPU-hours lost |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| `fifo` | 63 min | 35.2 h | 1096.0 h | 1,408 | 0.233 | 72.9% | 72.9% | 1 | 0 | 0 |
| `drf` | 0 min | 42 min | 39 min | 0 | 0.223 | 74.6% | 74.6% | 657 | 0 | 0 |
| `drf-topo` | 0 min | 42 min | 39 min | 0 | 0.223 | 74.6% | 74.6% | 705 | 0 | 0 |
| `drf-topo-backfill` | 0 min | 41 min | 39 min | 0 | 0.229 | 74.6% | 74.6% | 738 | 0 | 0 |
| `drf-topo-backfill-preempt` | 0 min | 37 min | 33 min | 0 | 0.188 | 74.7% | 74.6% | 910 | 1,247 | 1,870 |
| `fair` | 0 min | 29 min | 6.0 h | 0 | 0.196 | 74.6% | 74.6% | 543 | 750 | 188 |

### Philly, demand at 95% of capacity (1,650 GPUs)

| Scheduler | Wait p50 | Wait p95 | Longest large-job wait | Starved | Share spread | GPUs held | Useful | Split jobs | Preempted | GPU-hours lost |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| `fifo` | 10.2 h | 95.2 h | 1096.0 h | 2,681 | 0.206 | 81.2% | 81.2% | 78 | 0 | 0 |
| `drf` | 3.2 h | 26.2 h | 33.7 h | 16,067 | 0.280 | 88.4% | 88.4% | 5,528 | 0 | 0 |
| `drf-topo` | 3.2 h | 26.2 h | 33.7 h | 16,067 | 0.280 | 88.4% | 88.4% | 5,469 | 0 | 0 |
| `drf-topo-backfill` | 95 min | 25.3 h | 26.5 h | 14,671 | 0.283 | 88.4% | 88.4% | 5,534 | 0 | 0 |
| `drf-topo-backfill-preempt` | 26.6 h | 79.1 h | 97.3 h | 20,813 | 0.367 | 89.8% | 83.9% | 7,264 | 7,442 | 113,276 |
| `fair` | 2.2 h | 25.7 h | 31.6 h | 13,714 | 0.274 | 88.4% | 88.2% | 5,644 | 7,206 | 3,707 |
| `drf-topo-no-reservation` | 22 min | 6.0 h | 212.5 h | 1,628 | 0.382 | 88.4% | 88.4% | 5,130 | 0 | 0 |

### Alibaba PAI (6,742 GPUs, 148,286 jobs)

| Scheduler | Wait p50 | Wait p95 | Longest large-job wait | Starved | Share spread | GPUs held | Useful | Split jobs | Preempted | GPU-hours lost |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| `fifo` | 0 min | 91 min | 154.2 h | 730 | 0.163 | 56.0% | 56.0% | 5,684 | 0 | 0 |
| `drf` | 0 min | 5.7 h | 15.6 h | 9,912 | 0.160 | 56.3% | 56.3% | 5,972 | 0 | 0 |
| `drf-topo` | 0 min | 5.7 h | 15.6 h | 9,912 | 0.160 | 56.3% | 56.3% | 5,571 | 0 | 0 |
| `drf-topo-backfill` | 0 min | 2.4 h | 14.7 h | 2,836 | 0.191 | 56.4% | 56.4% | 5,440 | 0 | 0 |
| `drf-topo-backfill-preempt` | 0 min | 7.7 h | 16.9 h | 12,454 | 0.174 | 57.2% | 55.8% | 8,476 | 7,447 | 32,188 |
| `fair` | 0 min | 55 min | 18.2 h | 452 | 0.239 | 56.5% | 56.4% | 4,121 | 8,216 | 4,135 |
| `drf-topo-no-reservation` | 0 min | 12 min | 87.4 h | 170 | 0.249 | 56.4% | 56.4% | 5,252 | 0 | 0 |

### Preemption (Philly, 95%)

Checkpoints are hourly and resuming takes five minutes, where they are used.

| Rule | Wait p50 | Wait p95 | Starved | Share spread | Preempted | GPU-hours lost |
|---|--:|--:|--:|--:|--:|--:|
| No preemption | 95 min | 25.3 h | 14,671 | 0.283 | 0 | 0 |
| Youngest first, start again | 26.6 h | 79.1 h | 20,813 | 0.367 | 7,442 | 113,276 |
| Youngest first, checkpoints | 105 min | 27.3 h | 13,684 | 0.229 | 13,141 | 8,906 |
| Cheapest first, checkpoints | 80 min | 25.8 h | 11,617 | 0.230 | 10,560 | 3,952 |
| Cheapest first, lose at most 1 hour, start again | 2.0 h | 26.8 h | 13,842 | 0.247 | 10,256 | 4,947 |

### Waiting for a better placement

A job that fits on one node but is split runs 20% longer. Reservation after 12 hours.

| Philly load and limit | Wait p50 | Wait p95 | Split jobs | GPUs held |
|---|--:|--:|--:|--:|
| 80%, wait up to 0 | 0 min | 58 min | 940 | 76.2% |
| 80%, wait up to 10 min | 0 min | 57 min | 841 | 76.1% |
| 80%, wait up to 1 hour | 0 min | 48 min | 536 | 75.3% |
| 80%, wait up to 4 hours | 0 min | 36 min | 470 | 75.0% |
| 95%, wait up to 0 | 14.2 h | 86.9 h | 5,780 | 89.8% |
| 95%, wait up to 10 min | 13.3 h | 84.5 h | 5,558 | 89.8% |
| 95%, wait up to 1 hour | 11.3 h | 79.7 h | 5,378 | 89.7% |
| 95%, wait up to 4 hours | 8.0 h | 62.9 h | 4,933 | 89.5% |

### Idle GPUs (Philly, 95%)

Idle stretches are the ones recorded in the trace, where the utilisation of every GPU
was logged each minute. A reclaim is false if the job was within ten minutes of resuming.

| Policy | Wait p50 | Wait p95 | Starved | Idle GPU-hours | Recovered | Reclaims (false) |
|---|--:|--:|--:|--:|--:|--:|
| Detect only | 95 min | 25.3 h | 14,671 | 226,725 | 0 | 0 (0) |
| Reclaim from teams over quota | 0 min | 10.6 h | 3,626 | 144,565 | 82,102 | 12,123 (3,781) |
| Reclaim from anyone | 0 min | 9.9 h | 2,389 | 122,342 | 104,312 | 13,821 (4,067) |
| `fair`, reclaim from anyone | 0 min | 9.3 h | 2,435 | 87,794 | 138,836 | 19,412 (5,192) |

### Node failures (Philly, 80%)

Every node fails at random with the given mean time between failures and is back after
four hours. All policies meet the same failures.

| Between failures, checkpoints, policy | Wait p50 | Wait p95 | Node failures | Runs hit | Useful | GPU-hours lost |
|---|--:|--:|--:|--:|--:|--:|
| 1,000 h, no checkpoints, `fifo` | 115 min | 80.4 h | 493 | 673 | 67.6% | 219,204 |
| 1,000 h, no checkpoints, `fair` | 0 min | 4.1 h | 493 | 679 | 70.5% | 260,695 |
| 1,000 h, hourly, `fifo` | 63 min | 35.6 h | 493 | 636 | 73.0% | 2,030 |
| 1,000 h, hourly, `fair` | 0 min | 36 min | 493 | 517 | 74.6% | 1,421 |
| 200 h, no checkpoints, `fifo` | 9.2 h | 100.6 h | 2,502 | 3,732 | 49.7% | 757,789 |
| 200 h, no checkpoints, `fair` | 45.1 h | 295.9 h | 2,502 | 4,255 | 47.9% | 889,721 |
| 200 h, hourly, `fifo` | 64 min | 36.5 h | 2,502 | 3,134 | 72.9% | 11,066 |
| 200 h, hourly, `fair` | 0 min | 55 min | 2,502 | 2,806 | 74.6% | 6,252 |

### On Kubernetes

1,720 jobs of one day of Philly (day 64) on 356 GPUs in 79 nodes. The pods, the API server
and the schedulers are real; the nodes are KWOK nodes, which accept pods without running
containers. A driver submits each job as pods at its time and ends it when it has run long
enough. Kubernetes v1.35.8, kind v0.33.0, GitHub Actions `ubuntu-latest` (4 vCPU), 120
times faster than recorded.

| Scheduler | Wait p50 | Wait p95 | Mean wait | GPUs held | Longest large-job wait | Preempted | GPU-hours lost |
|---|--:|--:|--:|--:|--:|--:|--:|
| Default scheduler, `ResourceQuota` per team | 7.5 h | 33.5 h | 11.4 h | 66.9% | 35.6 h | 0 | 0 |
| Kueue v0.21.2, fair sharing, reclaim, topology-aware | 9 min | 17.7 h | 5.6 h | 78.8% | 47.7 h | 11 | 131 |
| This scheduler (`fair`) | 1 min | 12.4 h | 2.9 h | 89.0% | 21.1 h | 98 | 38 |

Kueue has each team's quota as `nominalQuota` in one cohort, borrowing without limit,
fair sharing, `reclaimWithinCohort: Any` and topology-aware placement. The plugin is given
each job's run time, exactly; Kueue does not use run times to order jobs.

Playing the trace faster makes every second a scheduler needs look longer, so the same day
was also played at half that speed:

| | Wait p50 | Wait p95 | Mean wait | GPUs held |
|---|--:|--:|--:|--:|
| Kueue, 120x | 9 min | 17.7 h | 5.6 h | 78.8% |
| Kueue, 60x | 7 min | 25.7 h | 7.1 h | 78.9% |
| Plugin, 120x | 1 min | 12.4 h | 2.9 h | 89.0% |
| Plugin, 60x | 1 min | 12.4 h | 3.0 h | 89.0% |

**Does the simulator predict the real scheduler?** It ran the same jobs on the same nodes:

| Scheduler | Wait p50 | Wait p95 | Mean wait | GPUs held | Longest large-job wait | Preempted | GPU-hours lost |
|---|--:|--:|--:|--:|--:|--:|--:|
| Default scheduler, measured | 7.5 h | 33.5 h | 11.4 h | 66.9% | 35.6 h | 0 | 0 |
| `fifo` in the simulator | 7.3 h | 34.1 h | 11.4 h | 66.9% | 35.6 h | 0 | 0 |
| Plugin, measured | 1 min | 12.4 h | 2.9 h | 89.0% | 21.1 h | 98 | 38 |
| `fair` in the simulator | 1 min | 12.4 h | 2.8 h | 89.0% | 19.8 h | 86 | 34 |

### Load

A burst of one-GPU pods on empty KWOK nodes, from the first submission until all are
bound. Both columns use the same binary, client limits (500 requests a second) and
hardware.

| Nodes | Pods | Pods per job | Without the plugin | With it |
|--:|--:|--:|--:|--:|
| 1,000 | 4,000 | 4 | 161 pods/s | 230 pods/s |
| 1,000 | 5,000 | 1 | 207 pods/s | 371 pods/s |
| 3,000 | 10,000 | 1 | 98 pods/s | 252 pods/s |

The plugin has already chosen the node, so the scheduler checks one node per pod instead
of scoring many.

One planning round over 5,000 nodes, 20,000 running and 2,000 waiting pods takes 104 ms
(`go test -bench Round ./plugin`, `results/load/round.txt`). It runs after every change,
at most every 20 ms.

The Philly trace ten times over, 804,360 jobs on 19,552 GPUs at 80% demand, takes `fair`
21 minutes to replay in 1.5 GB of memory; p95 wait is 27 minutes
(`results/load/philly-load80-x10.json`).

### Failures on a running cluster

`k8s/scripts/e2e.sh`, on a kind cluster with four workers and real kubelets, in CI on every
change:

- A scheduler that is killed while jobs run and wait: running pods stay, waiting jobs
  start under the new one.
- A worker that dies under a two-pod job: Kubernetes gave the pod up after 44 seconds,
  and its replacement ran on another node 0.9 seconds after it was created. The other pod
  kept running.

## What the numbers say

- **Hard quotas cause most of the waiting on Philly.** Borrowing alone takes p95 from
  35.2 h to 42 min at 80% demand.
- **A reservation protects large jobs.** At 95% on Philly it cuts the longest large-job wait
  from 213 hours to 27, and on PAI from 87 hours to 15.
- **Reserving late keeps the queue short for everyone else.** On PAI, waiting 12 hours before
  reserving brings p95 from 2.4 h to 32 min, with a longest large-job wait of 19 hours.
- **Preemption needs a limit on waste.** Restarting the youngest jobs loses 113,276
  GPU-hours at 95% and makes every wait longer. A one-hour cap loses 4,947. What it
  returns is fairness: the share spread falls from 0.283 to 0.247.
- **Waiting for a node pays when split jobs run slower.** Up to 4 hours of patience cuts
  p95 from 58 min to 36 min at 80%, and from 87 hours to 63 at 95%.
- **Reclaiming idle GPUs is the largest gain after borrowing.** At 95% it brings p95 from
  25.3 h to 9.9 h.
- **Checkpoints decide whether failures matter.** With one failure per node every 200
  hours, hourly checkpoints bring p95 from 295.9 h to 55 min.
