# Traces

Compact versions of two public GPU cluster traces. Both originals are licensed
under [Creative Commons Attribution 4.0](https://creativecommons.org/licenses/by/4.0/),
and so are these files. The MIT licence of this repository covers the code only.

| File | Source | Jobs |
|---|---|--:|
| `philly-jobs.csv.gz`, `philly-cluster.json` | [Microsoft Philly traces](https://github.com/msr-fiddle/philly-traces), August to December 2017 | 109,891 |
| `pai-jobs.csv.gz`, `pai-cluster.json` | [Alibaba PAI 2020](https://github.com/alibaba/clusterdata/tree/master/cluster-trace-gpu-v2020), days 14 to 28 | 148,286 |

Please cite the papers that published them:

- Jeon et al., "Analysis of Large-Scale Multi-Tenant GPU Clusters for DNN
  Training Workloads", USENIX ATC 2019.
- Weng et al., "MLaaS in the Wild: Workload Analysis and Scheduling in
  Large-Scale Heterogeneous GPU Clusters", USENIX NSDI 2022.

## What was changed

**Philly.** One row per job. The run time is the sum of its attempts and the GPU
count is the largest attempt's. Jobs with no attempt, no GPUs, unreadable times
or no end time are left out (7,434 of 117,325). The `idle` column is derived from
`cluster_gpu_util`: stretches of at least 15 minutes in which all of the job's
GPUs stayed below 5%. The table covers 79% of job time; the rest is treated as
busy.

**PAI.** One row per job, summed over its tasks. Fractional GPU requests are
rounded up to whole GPUs per job, which overstates demand because PAI shares
GPUs between jobs. Jobs without GPUs or without an end time are left out. The
twelve users with the most GPU demand keep their hashed name as team; the rest
are `other`. Job names are replaced by an index.

**Both cluster files.** Node sizes and GPU types come from the traces. NVLink
domains (two of 4 GPUs on an 8-GPU node), racks (16 nodes) and team quotas (in
proportion to GPU-hours demanded) are assumptions, because the traces do not
record them.

## Making them again

```bash
# Philly: download trace-data.tar.gz (1 GB) from the repository and unpack it
go run ./cmd/gpusched convert philly --job-log trace-data/cluster_job_log \
  --machine-list trace-data/cluster_machine_list \
  --gpu-util trace-data/cluster_gpu_util --out traces/philly-jobs.csv.gz

# PAI: unpack pai_job_table, pai_task_table and pai_machine_spec into one folder
go run ./cmd/gpusched convert pai --dir pai/ --from-day 14 --days 14 \
  --out traces/pai-jobs.csv.gz
```

## Columns

`id, team, user, submit_s, gpus, duration_s, gpu_type, cpu, mem_gb, priority,
status, trace_nodes, trace_wait_s, idle`. Times are seconds, `submit_s` from the
start of the trace. `trace_nodes` and `trace_wait_s` are what the original
scheduler did. `idle` holds `start:length` pairs from the start of the job.
