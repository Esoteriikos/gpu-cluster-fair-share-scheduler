# Plan: gpu-cluster-fair-share-scheduler

From the roadmap in `Github_Updates/github-roadmap.md`. Standards in `Github_Updates/projects/STANDARDS.md`.
Resume names this repo stands behind: "GPU Queue Lab" and "GPU Placement Replay".

**Key features:** team quotas, queueing, topology-aware placement, idle GPU detection.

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

## The baseline

First-in-first-out with static per-team quotas and first-fit placement. This
is what a Kubernetes cluster gives you with `ResourceQuota` per namespace and
the default scheduler: jobs start in submission order, a team is hard-capped at
its quota even when the rest of the cluster is empty, and pods land on the
first node that fits.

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

Both are production Kubernetes schedulers. This project is, up to level 2, a
discrete-event simulator that replays public traces through several policies; a
Kubernetes scheduler plugin tested on `kind` is level 3. The table compares
policies. Kueue and Volcano entries were checked against their documentation on
2026-12-25; "not described" means those pages do not mention it.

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

## Schedulers

1. `fifo`: the baseline. Submission order, hard quota per team, first node that
   fits. A job that cannot start is passed over, as Kubernetes would.
2. `drf`: weighted dominant share with aging, borrowing allowed, first node that
   fits.
3. `drf-topo`: adds topology-aware placement.
4. `drf-topo-backfill`: adds backfill behind a reservation.
5. `drf-topo-backfill-preempt`: adds limited preemption.

## Idle detection and reclaim

`internal/dcgm` parses the DCGM exporter's text format
(`DCGM_FI_DEV_GPU_UTIL` with its `Hostname`, `gpu`, `namespace` and `pod`
labels) and flags a GPU whose mean utilisation over a trailing window is below a
threshold. `gpusched idle` runs it against live exporters. The simulator feeds
the same detector from the idle stretches recorded in the Philly trace. A
reclaimed job keeps its progress and queues again when its idle stretch would
have ended. Measured: idle GPU-hours, GPU-hours recovered, change in wait, and
false reclaims (the job was within ten minutes of resuming).

## Levels

Levels follow `STANDARDS.md`:

1. **Works**: one command replays the Philly trace through every scheduler
   offline and prints the metrics. Hand-checked tests pass in CI.
2. **Measured**: every scheduler against `fifo` on both public traces, from a
   script into `results/` and the README, including where fair share loses.
3. **Hard part**: preemption that costs less than it returns (checkpoint-aware
   victim choice), waiting a bounded time for a better placement, and the same
   policies as a scheduler plugin on `kind`, with tests showing each helps.
4. **Proven**: failure and load tests, limits stated, write-up.

## Status

Level 2 of 4, 2026-12-26.

- [x] Level 1: simulator, five schedulers, two public traces, idle detection, CI
- [x] Level 2: `scripts/results.sh` regenerates every number in the README
- [ ] Level 3
- [ ] Level 4

What level 2 showed, and what it means for level 3:

- Borrowing is worth more than any other piece on Philly. The policies that add to
  it barely differ until demand nears capacity.
- Preemption that restarts jobs loses more than it returns at 95% demand. Level 3
  should choose victims by work lost since their last checkpoint.
- Under pressure, more jobs starve below quota with borrowing than with hard quotas.
  Level 3 needs a way to hold some borrowed GPUs back for their owner.
- The reservation is a trade. It caps the longest large-job wait (27 hours against 213
  on Philly at 95%) and raises everyone's p95 (25 hours against 6). Level 3 should
  try reserving only for jobs that have already waited some minimum time.
- Topology-aware placement still splits thousands of jobs that fit on one node,
  because it never waits. A bounded wait for a better placement is the next step.
- Reclaiming idle GPUs helps most, and three in ten reclaims come just before the
  job resumes. A longer window should lower that; the trade is not measured yet.

## Decisions

- **2026-12-25** Go with no third-party dependencies: the standard library
  covers flags, CSV, JSON, heaps and HTTP.
- **2026-12-25** Ship compact derived traces in `traces/` rather than ask for a
  1 GB download. CC BY 4.0 permits it with attribution.
- **2026-12-25** Neither trace records quotas. Each team's quota is its share of
  the GPU-hours demanded in the period replayed, and never less than its largest
  job. That is knowledge a real operator would not have, and it favours `fifo`.
- **2026-12-25** Neither trace has NVLink or rack data. Nodes with 8 GPUs get two
  4-GPU domains and racks hold 16 nodes. This is an assumption.
- **2026-12-25** Replay Philly over days 42 to 91. Jobs ramp up before that and
  tail off after, and over the whole trace mean demand is a third of capacity.
  In those weeks the original cluster ran up to 2,418 of its 2,490 GPUs.
- **2026-12-25** `--load` removes nodes until mean demand is a set share of
  capacity. On all 2,490 GPUs only the quotas in `fifo` ever make a job wait, so
  the other policies cannot be told apart.
- **2026-12-25** Preempted jobs start again from where that run began: no
  checkpoints. Their lost work is reported, not hidden.
- **2026-12-25** PAI teams are users. The trace's `group` tag marks repeats of the
  same job (317,000 groups), not organisations.
- **2026-12-25** Idle stretches are recorded data, not a random model. Philly
  gives the utilisation of every GPU each minute; a stretch counts when all of a
  job's GPUs stay below 5% for 15 minutes. A minute without a sample ends it.
- **2026-12-25** A job past its estimate is expected to run as long again.
  Treating it as about to finish showed GPUs that were not free and let backfill
  pass the reserved job.
- **2026-12-25** Look 1,024 jobs past a blocked one. At 64, p95 wait on PAI was 5.1
  hours instead of 2.4, because jobs waiting for one full GPU type hid the rest.
- **2026-12-25** `fifo` passes over jobs that cannot start. Stopping at the first one
  made the baseline weaker than what Kubernetes does.
- **2026-12-25** A reclaimed job returns when its idle stretch would have ended. The
  first version queued it at once, so it took its own GPUs back and the hours
  "recovered" were not real.
- **2026-12-26** Keep the reservation on by default and offer `--no-reservation`. Fair
  share looked worse than `fifo` on PAI until a run without the reservation showed
  that the reservation, not the ordering, was the cause.
