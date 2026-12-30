# Headless campaigns replace registered project workspaces

Accepted on 2026-10-05 for `feat/new-approach-refinement`.
This decision replaced the project ledger (ADR 0001), the workspace workflow (ADR 0008), and the dashboards (ADRs 0002 and 0006). Those four records were deleted on 2026-12-24; Git history has them.
ADRs 0003, 0004, 0005, and 0007 still govern telemetry collection and its archive.

The controller accepts portable task bundles through `/api/v1/campaigns`.
Each task declares an argument vector, resources, required output files, and optional dependencies.
The source project owns scientific methods and evaluations.
Only its runner directory translates portable experiments into a controller request.
The controller never interprets evaluation scores or imports the project package.

The controller owns source snapshots, remote staging, SQLite state, submission receipts, retries, and result retrieval.
Its data directory replaces per-project `unityHPC/run.sh`, `.unity_state`, and `.unity-workspace` as the source of execution state.
Campaign identity now names a durable execution object.
Historical campaign labels retain their previous meaning in the compatibility interface.

The controller records a submission intent before SSH.
A unique job name identifies each attempt.
A remote `flock` protects the submission receipt.
It also protects the script write. The Worker sends the script to the same remote command that calls `sbatch`. See [ADR 0030](0030-send-job-script-with-submission.md).
After a restart, the controller reconciles the intent with Slurm before any further submission.
A missing receipt does not prove rejection.
An uncertain attempt remains fenced until there is evidence.
The Worker searches the queue and accounting by job name to recover jobs that ended before it saw them. See [ADR 0029](0029-reconcile-ended-jobs-after-a-lost-reply.md).
Since 2026-12-23, a submission that provably created no job returns to `waiting` and uses no attempt.
Proof is a full submit limit, a confirmed connection failure before the remote command or `sbatch` could run, or an explicit script-write failure before `sbatch`.

Since 2026-12-24, the controller can also withdraw an uncertain attempt.
Before that date, an attempt whose job never reached Slurm held its slot and kept its campaign open without end.
Each job creates the start marker `receipts/<job name>.start` as its first step. The marker is a symbolic link with the target `started`.
When Slurm shows no job for 10 minutes, the controller takes the receipt lock and tries to create the same link with the target `withdrawn`.
The file system lets only one of them create the link.
If the controller wins, a job that Slurm creates later ends before it does any work, so the task can start a new attempt with a new job name.
If the job wins, or if a receipt exists, the controller keeps the attempt.
The controller never withdraws an attempt whose job script has no start marker, because a version before 0.33.0 wrote that script.
A withdrawn attempt uses nothing of `max_attempts`, because it ran no work.
The alternative was to submit again after a long wait. It was rejected, because a wait proves nothing about a job that Slurm creates later.

Automatic retries apply only to declared infrastructure states: `NODE_FAIL`, `PREEMPTED`, and `BOOT_FAIL`.
Retries preserve the task output directory and hardware request.
The retry budget persists in SQLite.
Application failures require a new campaign.
Artifact transfer retries do not repeat compute.

A model class has one durable hardware fingerprint across campaigns.
The fingerprint includes typed GPU GRES, count, exact device name, expected memory, features, and optional node or UUID restrictions.
The job checks the device before scientific work starts.
The controller checks the returned device evidence before it marks outputs complete.
The first accepted result also binds the reported device name and memory.
A new hardware regime requires a new explicit class identity.
See [ADR 0020](0020-gpu-options-and-work-pools.md) for `gpu_options` and work pools.

The planner checks live catalog age, partition access, features, capacity, walltime, and known account or QOS limits.
Historical wait percentiles rank compatible partitions.
They do not guarantee start times or justify delayed submission.
Slurm retains scheduling authority.
Unknown telemetry remains unknown.

Global task and GPU ceilings are current service policy.
They apply across campaigns on each scheduling pass.
Execution paths, account settings, and campaign concurrency remain frozen with the accepted declaration.
CPU tasks can use additional task slots without raising the GPU ceiling.
A task holds its slot until Slurm reports that its job ended. Since 2026-12-24, a task whose results are still in transfer holds no slot.
Lower ceilings fence new admissions and preserve accepted jobs.

The controller starts without Node or a dashboard build.
Project registration routes answer HTTP 410.
On 2026-10-08 the repository dropped the compatibility mode: the project registry, workspace modules, scaffold templates, agent personas, dashboards, and their tests were removed.
Existing data directories keep their old files; the controller reads only the campaign journal and the telemetry archive.

The interface and operator procedure are in [backend-campaigns.md](../../../docs/reference/backend-campaigns.md).
The live evidence is in [unity-backend-capabilities.md](../../../docs/research/unity-backend-capabilities.md).
