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

Both are real Kubernetes schedulers; this project is, at levels 1 and 2, a
discrete-event simulator that replays public traces against several policies.
A Kubernetes scheduler plugin tested on `kind` is level 3. The comparison
below is about the policies, not the deployment.

| Piece | Kueue | Volcano | Here |
|---|---|---|---|
| Queue order | StrictFIFO or BestEffortFIFO per ClusterQueue; weighted fair sharing across cohorts (DRF on usage above nominal quota) | Queue `weight` and `proportion` plugin; `priority` and `drf` plugins inside a queue | Weighted DRF across teams plus priority aging so a long wait raises a job's rank |
| Quotas | `nominalQuota`, borrowing and lending limits in a cohort | Queue `guarantee` and `capability` | Guaranteed quota per team, borrowing of idle capacity up to a cap |
| Gang | Yes (all pods of a Workload admitted together) | Yes (`minAvailable`) | Yes, all GPUs at once |
| Backfill | None beyond BestEffortFIFO skipping a blocked head | `backfill` action, only for BestEffort jobs that request no resources | EASY backfill: a small job runs ahead of the blocked head only if its estimated duration fits before the head's reservation |
| Preemption | By priority inside a ClusterQueue, reclaim within cohort | `preempt` and `reclaim` actions | By share deficit, with limits: a job is not preempted in its first N minutes and at most K times |
| Topology | Topology-aware scheduling (alpha) via `podset-required-topology` levels | HyperNode network topology (v1.11+); `binpack` and `numa` plugins | Node, then NVLink domain, then rack, scored at placement time with the queue order |
| Durations | Not used | Not used | Estimated durations drive backfill reservations and starvation thresholds |
| Idle GPUs | None | None (device sharing is a separate feature) | Allocated-but-idle detection from utilisation samples with a reclaim policy, and its effect measured |
| Evaluation | None shipped | None shipped | Simulator over the Philly and Alibaba PAI traces with per-team wait, fairness, starvation, utilisation and fragmentation |

The gaps this project aims at: neither scheduler uses estimated durations, so
neither can backfill a real job safely; neither looks at whether an allocated
GPU is doing anything; and neither ships a way to replay a trace and see what a
policy change would have cost.

## Cluster model

- **Node**: id, GPU count, GPU type, NVLink domains (sets of GPU indices that
  share a fast link), rack, and switch. Capacity also has CPU cores and memory
  so dominant resource fairness has more than one dimension.
- **Team**: name, guaranteed GPU quota, weight for fair share, borrow cap.
- **Job**: id, team, GPUs requested, gang (all-or-nothing, the default), GPU
  type constraint, priority, estimated duration, actual duration, submit time.
  CPU and memory requests per GPU default to a per-cluster ratio when the trace
  has none.

## Trace inputs

- **Microsoft Philly** (`msr-fiddle/philly-traces`, CC BY 4.0, ATC'19). 117,325
  jobs, 14 virtual clusters, August to December 2017, with the actual placement
  of every attempt (server and GPU ids). Virtual clusters become teams. Shipped
  in `traces/` as a derived compact CSV so the quickstart runs offline; the
  script that derives it from the raw 1 GB tarball is in `cmd/`.
- **Alibaba PAI 2020** (`alibaba/clusterdata`, `cluster-trace-gpu-v2020`,
  CC BY 4.0, NSDI'22). Over 6,500 GPUs on about 1,800 machines, July to August
  2020, with per-task CPU, memory and fractional GPU requests and GPU types.
  Users are grouped into teams by the `group` tag.
- **Synthetic generator**: Poisson arrivals per team with configurable bursts,
  log-normal durations, GPU counts drawn from {1, 2, 4, 8, 16, 32}. Used for
  hand-checked tests and for scenarios the traces do not contain.

Estimated durations: the traces record actual durations only. The simulator
gives each job an estimate equal to the actual duration times a log-normal
error with configurable spread, and the error is reported with every result.
Level 1 uses exact estimates (spread 0) unless told otherwise.

## Simulator

Discrete events: job arrival, job completion, utilisation sample, scheduler
tick. State: free GPUs per node, running jobs with their placement, queue per
team. Metrics:

- Queue wait p50 and p95 per team and overall.
- Fairness: time-averaged deviation of weighted dominant shares across teams
  that have a backlog (standard deviation and Jain's index). Zero means every
  backlogged team holds the same weighted share.
- Starvation events: a job that waited longer than both a floor (default 4 h)
  and a multiple of its estimated duration (default 2x) while its team was below
  quota.
- GPU utilisation: allocated GPU-hours over capacity GPU-hours, and separately
  busy GPU-hours (allocated and not idle) when the idle model is on.
- Fragmentation: time-averaged fraction of free GPUs that sit on partly
  occupied nodes, and the count of scheduling rounds where the cluster had
  enough free GPUs for the head job but no node set could hold it.

## Schedulers

1. `fifo`: submission order, hard quota per team, first-fit placement. The baseline.
2. `drf`: weighted DRF ordering with priority aging, first-fit placement.
3. `drf-topo`: as `drf` with topology scoring (same node, then same NVLink domain, then same rack).
4. `drf-topo-backfill`: adds EASY backfill behind a reservation for the blocked head job.
5. `drf-topo-backfill-preempt`: adds limited preemption when a team sits below its guaranteed quota while another team is over its share.

## Idle detection and reclaim

Each running job carries a utilisation profile. At level 1 the profile is
synthetic: a per-job active fraction plus idle stretches drawn from a
configurable distribution, which stands in for the DCGM samples a real cluster
would have. The detector flags a GPU idle when its trailing-window mean
utilisation is below a threshold for at least W minutes. The reclaim policy
takes idle GPUs back from jobs whose team is over its share and gives them to
the queue; the job is preempted with the usual limits. Measured: GPU-hours
recovered, queue wait change, and false reclaims (job resumed within the
window after reclaim).

## Levels

Levels follow `STANDARDS.md`:

1. **Works**: `go run ./cmd/gpusched simulate --trace traces/philly-jobs.csv.gz`
   runs every scheduler on the Philly trace and prints the metrics above.
   Tests on hand-checked toy traces pass in CI.
2. **Measured**: per-scheduler metrics on both public traces against `fifo`,
   written to `results/` by a script, in the README, including where fair share
   loses on utilisation.
3. **Hard part**: a Kubernetes scheduler plugin running the same policies on
   `kind`, with tests showing each piece (aging, backfill reservation,
   preemption limits, idle reclaim) helps.
4. **Proven**: failure and load tests, limits stated, write-up.

## Done means (level 1)

- One command, no network, prints per-team wait p50/p95, fairness, starvation,
  utilisation and fragmentation for all five schedulers on the Philly trace.
- `go vet ./...` and `go test ./...` pass; CI runs them on every push.
- README in the standards layout with real output and the trace licences.

## Decisions

- **2026-12-25** Go with no third-party dependencies at level 1: `flag` for the
  CLI, `encoding/csv` and `encoding/json` for traces, `container/heap` for the
  event queue. Nothing to pin, nothing to audit.
- **2026-12-25** Ship a derived compact CSV of the Philly job log in `traces/`
  rather than ask a stranger to download a 1 GB tarball. CC BY 4.0 permits
  this with attribution. The raw files stay out of git (`data/` is ignored).
- **2026-12-25** Team quotas for Philly are not in the trace. Quota per
  virtual cluster is set proportional to its share of total GPU-hours demanded,
  rounded to whole GPUs, and weights equal quota shares. This is recorded in the
  cluster file so another choice is one edit away.
- **2026-12-25** Philly's trace gives no NVLink or rack data. The cluster file
  assigns 8-GPU nodes to two 4-GPU NVLink domains each (the DGX-1 layout of
  that era) and groups nodes into racks of 16 in machine-id order. This is a
  stated assumption, not data.
- **2026-12-25** Preempted jobs restart from scratch at level 1 (no checkpoint
  model). This makes preemption cost visible in the numbers rather than hidden.
