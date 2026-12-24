# Unity backend data capabilities

Assessment date: 2026-10-05 in America/New_York. Live probes continued into 2026-10-06 UTC. The initial survey used SSH with bounded read-only commands. Filesystem and runtime probes ran in controller-managed, GPU-free compute allocations. Read-only queries had command timeouts, and compute probes had Slurm walltime limits.

## Live observations (2026-10-06 UTC)

The cluster reported Slurm `25.11.8`, `sched/backfill`, and `select/cons_tres`. Accounting enforcement included associations, limits, and QOS. `PrivateData=none` allowed accounting queries for other users in tested windows. That observation describes the account's access at probe time, not a future access guarantee.

`AccountingStorageTRES` included CPU, memory, energy, disk, pages, typed GPUs, `gres/gpumem`, and `gres/gpuutil`. `JobAcctGatherType=jobacct_gather/cgroup`, `JobAcctGatherFrequency=task=30`, and `AccountingStoreFlags=job_comment,job_script` were visible. Retention flags do not guarantee unrestricted access to other users' scripts or comments.

## What one bounded survey can read

| Source | Readable data | Limits and use |
| --- | --- | --- |
| `scontrol show node -o` | Node CPU capacity, memory, features, state, GRES, allocated TRES, partitions | Features expose CPU families and model flags, not runtime firmware or software versions. |
| `scontrol show partition -o` | Account, group, QOS access, walltime, node sets, priority tier, preemption mode | Access decisions need account and group identity. A visible partition is not always usable. |
| `sinfo` | Node and partition state, CPU allocation, configured and allocated GRES | Allocation measures reserved capacity. Missing `FreeMem` stays unknown. |
| `squeue` | Pending and running jobs, requested resources, reasons, current nodes | Reasons explain present blockers. They do not guarantee a future start time. |
| `sacctmgr show assoc/qos` | Account associations, allowed QOS, job and resource ceilings | Blank fields can mean inherited or absent limits. Slurm remains the policy authority. |
| `sshare` | Fairshare factor and effective usage | The factor changes with usage. |
| `sprio --user` | Weighted age, fairshare, job size, partition, QOS, and TRES priority components | Returns one row per candidate partition of each pending job; deduplicate job IDs before counting. Does not predict a guaranteed start time. |
| `sdiag` | Scheduler and backfill cycles, queue depth, controller load, RPC counters | Cluster-wide counters with explicit reset boundaries, not permanent per-job history. |
| `scontrol show reservation -o` | Reserved nodes, resource counts, time windows, flags, permitted accounts | A visible reservation does not grant access. Maintenance can restrict configured capacity. |
| Unity helper scripts | GPU fleet memory and classes, accessible idle allocation, account usage | Noninteractive SSH needs `/modules/user-resources/bin` on `PATH` and `PAGER=NONE`. |
| `df`, quota tools | Mounted filesystem capacity and available quota, where permitted | Scheduler memory is RAM, not disk capacity or GPU memory. `/work`, `/home`, and `/scratch` are NFS-backed VAST storage; do not use mount root capacity as an account budget. |
| `sstat` | Running job-step CPU and memory statistics | Available fields depend on ownership and accounting settings. No historical time series is implied. |

See Unity's [GPU guide](https://docs.unity.rc.umass.edu/documentation/tools/gpus/), [helper guide](https://docs.unity.rc.umass.edu/documentation/jobs/helper_scripts/), [quota guide](https://docs.unity.rc.umass.edu/documentation/managing-files/quotas/), and the Slurm [sstat manual](https://slurm.schedmd.com/sstat.html). Compute-node local storage requires a probe inside an owned allocation.

### Complete installed field inventory

The installed clients expose 120 `sacct` fields, 52 `sstat` fields, and 117 named `squeue` fields. The [field inventory](slurm-readable-fields-2026-10-06.json) preserves their complete lists and successful command return codes. The queue client also exposes 51 short format codes. A listed field does not guarantee a populated value or unrestricted visibility for every job.

Queryable fields extend beyond the scheduled collector's 25-column accounting export. They include CPU frequency, page and virtual-memory statistics, disk reads and writes, energy measurements, and resource usage maxima. Use them for targeted checks after verifying values and access.

### Additional measurements inside an allocation

NVIDIA's monitoring interface can expose device clocks, temperature, power limits, performance state, ECC counters, and active compute processes, subject to GPU, driver, and access policy. Unsupported values remain `N/A`. See the [nvidia-smi reference](https://docs.nvidia.com/deploy/nvidia-smi/index.html). Read device measurements only inside an owned allocation, restricted to its assigned UUIDs. Historical device curves require prior collection.

## Historical data and retention

`sacct` returned job identities, users, accounts, partitions, requested TRES, allocated TRES, timestamps, exit codes, and exact node lists (`NodeList`). Step rows returned `MaxRSS`, `TotalCPU`, disk statistics, GPU memory, and GPU utilization where collected. The [sacct manual](https://slurm.schedmd.com/sacct.html) separates allocation records from job steps.

On 2026-10-06 UTC, `sacctmgr show configuration` reported `PurgeJobAfter=NONE`, `PurgeStepAfter=NONE`, `PurgeEventAfter=NONE`, `PurgeUsageAfter=NONE`, and `Archive*=no`. These values show no configured age purge at probe time. They do not establish when the current database began or whether older data survived migrations.

Bounded all-user windows returned these job allocation row counts (Slurm selects jobs that overlap the interval):

| Explicit window (2026-10-06 probe) | Job allocation rows | Explicit window | Job allocation rows |
| --- | ---: | --- | ---: |
| 2026-07-08, 12:00 to 12:01 | 3,802 | 2026-10-01, 12:00 to 12:01 | 6,106 |
| 2026-07-15, 12:00 to 12:01 | 3,962 | 2026-07-01, 12:00 to 12:01 | 0 |
| 2026-08-01, 12:00 to 12:01 | 3,976 | 2026-04-01, 12:00 to 12:01 | 0 |
| 2026-08-15, 12:00 to 12:01 | 5,186 | 2026-01-01, 12:00 to 12:01 | 0 |
| 2026-09-01, 12:00 to 12:01 | 2,091 | 2025-10-01, 12:00 to 12:01 | 0 |
| 2026-09-06, 12:00 to 12:01 | 5,590 | 2024-10-01, 12:00 to 12:01 | 0 |
| 2026-09-15, 12:00 to 12:01 | 5,221 | | |

Empty windows do not prove a retention cutoff; they can reflect absent jobs, database migration, or visibility differences. Tested accessible history reaches 2026-07-08, and the earliest retained timestamp remains unknown. The four additional probes each completed within 20 seconds. Their exact arguments, return codes, counts, and durations appear in [the probe record](accounting-window-probe-2026-10-06.json).

`sreport cluster utilization` returned daily aggregate CPU usage for October 4 to 5, 2026. `sacctmgr show event` returned node `DRAIN` and `BOOT` events with reasons and timestamps. Historical jobs and node events do not reconstruct every free or allocated transition, historical available memory, or availability curves; forward `sinfo` snapshots are required for those.

## GPU allocation versus actual use

`AllocTRES` identifies allocated GPU type and count, not computational utilization. `TRESUsageInMax` on sampled job steps on 2026-10-06 contained recorded GPU high-water marks:

| Job step | Allocated hardware | Recorded high-water evidence |
| --- | --- | --- |
| `65009754.batch` | One A100 | `gres/gpumem=6130M`, `gres/gpuutil=42` |
| `65069626.batch` | One A100 | `gres/gpumem=74844M`, `gres/gpuutil=100` |
| `65070742_1.batch` | Four 2080 Ti GPUs | `gres/gpumem=25278M`, `gres/gpuutil=375` |
| `65167883.batch` | One A100, 7-second failed job | `gres/gpumem=0`, `gres/gpuutil=0` |

Slurm can sum GPU utilization across devices in step accounting (`375` does not mean one device exceeded 100%). These step summaries are peaks, not time-weighted utilization or per-second curves. Missing records stay unknown. See the [GRES manual](https://slurm.schedmd.com/gres.html).

Controller jobs record their assigned GPU UUIDs, exact name, reported memory, node, and driver before execution. The controller does not probe GPUs on compute nodes without an owned allocation.

## Exact hardware and accessible placement

The A100 80 GB profile requires feature `a100-80g&sapphirerapids` and `NVIDIA A100-SXM4-80GB` with 81,920 MiB reported memory. An earlier 81,151 MiB assumption caused job rejections until live attestations on `gpu014`, `gpu017`, and `gpu018` measured 81,920 MiB (driver versions `580.178.04` and `595.91.07`). Typed `gpu:a100:1` alone matches multiple A100 memory variants, so requests must pair GRES, features, and device checks. The hardware class does not pin the driver version.

At probe time on 2026-10-06, nodes `gpu013` to `gpu024` exposed those features across `gpu-preempt`, `superpod-a100`, and `gpu` (`gpu022` to `gpu024`). `superpod-a100` excluded this account through its allowlist, so visible partitions must be filtered by account access. `gpu` and `gpu-preempt` had a 14-day walltime limit (`OFF` and `REQUEUE` preemption). The user association allowed `normal`, `long` (1,000 jobs and 2,000 submissions per user), and `short` (4 hours, 2 nodes, 1 submission per user) QOS. Other users can consume shared capacity after any observation.

## Bounded operator queries

Use `whoami` for the remote username, because inherited `$USER` produced empty history in an initial probe. Use explicit date intervals and restricted accounts before wider queries.

```bash
timeout 25 sacct -u "$(whoami)" -S 2026-10-01 -E 2026-10-02 -P -n \
  -o JobID,User,Account,Partition,NodeList,ReqTRES,AllocTRES,Submit,Start,End,ElapsedRaw,TotalCPU,MaxRSS,TRESUsageInMax

timeout 25 sacctmgr -n -P show event \
  Start=2026-10-05T20:00 End=2026-10-05T21:00 \
  format=Cluster,NodeName,Start,End,State,Reason

timeout 15 sacctmgr show configuration
timeout 25 sreport -n -P cluster utilization Start=2026-10-04 End=2026-10-05 -t Hours
```

Historical backfills must use bounded daily chunks and durable progress. The collector's 7-day automatic window protects the login node from unbounded recovery queries.
