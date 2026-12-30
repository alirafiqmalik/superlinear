# Headless campaign architecture

> Mirror of [`ARCHITECTURE.md`](../../ARCHITECTURE.md) — edit the canonical source outside `.superlinear/`.

## Ownership

The [campaign contract](adr/0009-headless-campaign-controller.md) separates scientific decisions from cluster operations. Only the runner needs Unity-specific settings in a project.

| Component | Owns | Interface |
|---|---|---|
| Research project | Experiment YAML, datasets, models, scientific checks, and result schemas | Portable commands and result files |
| Project runner | Hardware requirements and translation into a declaration | Experiment bundle and campaign JSON |
| Plugin | Skills and the controller address | MCP over HTTP |
| Controller | Source snapshots, placement, hardware locks, attempts, retries, and retrieval | SSH, rsync, and Slurm commands |
| Slurm | Allocation, priority, backfill, and preemption | Job IDs and scheduler observations |

## Execution flow

A read-only plan checks the declaration and ranks compatible partitions. This sequence follows one accepted task with local managed storage through a successful attempt.

```mermaid
sequenceDiagram
	participant R as Runner
	participant C as Controller API
	participant J as Campaign journal
	participant S as Stager
	participant W as Worker
	participant U as Unity
	participant A as Archive threads
	R->>C: Submit declaration
	C->>C: Publish immutable bundle objects
	C->>J: Accept campaign, tasks, and hardware locks
	C->>S: Wake for staging
	C-->>R: Return campaign identity
	S->>J: Claim campaign
	S->>U: Upload missing source and assets
	S->>J: Record staged
	S->>W: Wake for admission
	W->>J: Record submission intent and unique job name
	W->>U: Send script on stdin and run sbatch
	U-->>W: Submission receipt
	W->>J: Record receipt
	U->>U: Attest hardware and run command
	W->>U: Observe jobs on a later pass
	U-->>W: Terminal observation
	W->>J: Record fetching and request archive
	A->>U: Snapshot and retrieve selected files
	A->>A: Publish the local archive
	A->>J: Record archive receipts
	W->>J: Record verified outputs and task outcome
	R->>C: Read result events after cursor
	C-->>R: Events, artifacts, and next cursor
```

All attempts of a task share one output path so a retry can use earlier checkpoints.
The controller collects available diagnostics for every attempt, including job logs, attestations, GPU samples, and idle evidence.
Only declared outputs count toward completion. The project checks their scientific meaning.
For unmanaged campaigns the Worker retrieves the files itself.

## Task lifecycle

[The lifecycle](../../controller/campaign_lifecycle.py) takes records, an input, and any time the rule needs. It performs no I/O. A `Decision` can include a step with the next task state and fields, an effect, or both.
The Worker records a step without an effect directly.

| Effect | What the Worker does and records |
|---|---|
| `cancel_job` | Cancel the live Slurm job, then record `cancelling` with the job ID and observation. |
| `salvage` | Record `fetching`, collect available evidence, then record `salvaged()` as cancellation, failure, or a return to `waiting` with a retry time. |
| `retrieve` | Record `fetching`, retrieve and check outputs, then record `delivered()` with artifact metadata or `undelivered()` with the error. |
| `withdraw` | Ask Unity about an uncertain attempt that Slurm does not show, then record `withdrawn()`: `accepted` with the job ID, `uncertain` for another check, or a return to `waiting`. |
| `hold` | Record the step if present. Take no further action on this task in this phase. |
| `admit` | Check staging, capacity, placement, and any scratch lease. If eligible, record intent before `sbatch` and the outcome afterward. |

The journal commits the intent, attempt row, task state, and result event together.
If the receipt is missing, the Worker looks up the unique job name. It never resubmits an uncertain attempt.
A start marker on Unity lets only one of two parties go on: the job of the attempt, or the controller that withdraws it. After a withdrawal the task gets a new attempt with a new job name. See [ADR 0009](adr/0009-headless-campaign-controller.md).
When the failure proves that Slurm holds no job, the task returns to `waiting` and the attempt number is used again.
The journal derives campaign state from task states. In a work pool, one completed task triggers cancellation of the remaining work.
See [states](../../docs/reference/backend-campaigns.md#task-and-campaign-states) and [failure and recovery](../../docs/reference/backend-campaigns.md#failure-and-recovery).

## Lanes

Each configured cluster has a lane: its own settings, Catalog, limits, `campaigns.lock`, Worker, Stagers, and archive threads. So a cluster that does not answer delays no other cluster.
[`clusters.lane`](../../controller/clusters.py) sets the cluster that a thread serves. The settings, locks, and journal queries for work follow it. The frozen SSH alias of a campaign selects its lane.
Lanes share the journal, the bundle objects, the activity log, and Google Drive. While the login to a cluster with a [manual login](../../docs/guides/ssh-access.md#use-a-cluster-with-a-manual-login) is closed, its lane waits, except for uploads to Google Drive. See [ADR 0023](adr/0023-one-lane-for-each-cluster.md).

## Worker pass

One Worker for each lane runs one pass at a time. It waits up to `poll_seconds` between passes. A Stager can wake it sooner. If a pass admits work and defers more eligible work, the next pass starts immediately.

| Work | Holds `campaigns.lock` | Outside the lock |
|---|---|---|
| Campaign requests | New acceptance, cancellation, settings changes | Plans, listings, result reads, and identical resends |
| Worker | Reconciliation, unmanaged retrieval, placement, intent, and submission | Catalog refresh and batched Slurm observations |
| Staging and assets | Asset catalog changes and capacity checks for missing cached assets | Bundle reads, uploads, and asset copies |
| Managed results | Result capacity check and extra retry reservation | Snapshot, retrieval, checkpoint copies, and Drive transfers |
| Storage | Scratch lease changes | Storage index scans, bundle import, retirement, and orphan sweep |

Bundle publication, import, retirement, and the orphan sweep of all lanes hold `bundles.lock`. An acceptance takes it after `campaigns.lock` for its last conflict check, the publication, and the commit. No remote command runs under it.

Before taking the lock, the Worker groups active jobs by SSH host and identity and queries up to 200 names per batch. It discards an answer if the task identity changed after the query.
Under the lock, it reconciles all unfinished campaigns before it admits new tasks, oldest campaign first.
Holding the lock through submission prevents cancellation between the eligibility check and `sbatch`. One remote command writes the script from standard input and calls `sbatch` under the receipt lock.

The Worker counts the tasks, nodes, CPUs, and GPUs of the task slots by QOS and across the account. Each task uses its own QOS or its campaign's frozen default.
A task holds its slot from the submission intent until Slurm reports that its job ended. Result transfer holds no slot.
On a cluster with a limit of hours, a task also needs [enough free hours](adr/0024-fit-jobs-to-the-remaining-hours.md), or it waits.
Accepted and uncertain submissions add to the totals. After an admission exception, the Worker recounts because an intent may already have committed.
A campaign error leaves other campaigns eligible for the pass unless the journal cannot record the error.

## Staging

A large input can take longer to upload than the command takes to run. Keeping pinned assets on Unity lets a Stager verify and reuse them across campaigns.

![Three campaigns took about 11 to 25 minutes each to stage before asset reuse and 25 to 37 seconds each afterward.](../../docs/assets/upload-timing.svg)

A slow upload would delay unrelated jobs if it ran in the Worker pass. These two measurements start at acceptance on different days.

![One job finished within 34 minutes of acceptance while the other campaign spent more than 38 minutes in staging.](../../docs/assets/phase-times.svg)

[Stagers](adr/0021-uploads-outside-the-worker-pass.md) claim ready campaigns in order of readiness. File locks enforce `max_concurrent_stagings` across processes.
Claims prevent concurrent uploads to the same source or asset. Staging can proceed even when all task slots are full.
A Stager holds a staging claim and reads bundle objects or a legacy archive without `campaigns.lock`.
The claim protects the campaign, its storage, and the legacy archive even after cancellation.
After a crash, recovery stops local process groups and checks remote writer locks before it releases the claim.

A Stager checks the Unity source cache under a lock for the bundle digest.
It requires real directories and a matching digest marker. It preserves unexpected links and conflicting files for inspection.
On a miss, it transfers a temporary archive to a private directory and verifies the archive digest.
It extracts the source and removes the archive before it publishes the read-only snapshot.
The campaign links to that snapshot. A legacy source directory can stay in place if its archive marker matches. See [source paths and timing](../../docs/reference/backend-campaigns.md#source-reuse-and-delivery-latency).

## Hardware class

The journal locks each GPU model class to a fingerprint across campaigns.
One exact GPU model uses typed GRES. A list of [GPU options](../../docs/reference/backend-campaigns.md#accept-several-gpu-models) uses an untyped count and a feature constraint. The fingerprint covers the whole list. The attestation records the assigned model.
The job and controller use the same [device match rule](../../controller/attestation.py) before the command and after retrieval.
Only a single-model request also binds the observed device names and memory.
A [minimum GPU memory](../../docs/reference/backend-campaigns.md#let-the-cluster-choose-the-gpu) names no hardware. The Planner fits it to the campaign's cluster as GPU options, and the fingerprint covers the request.
The lock of a class also names its cluster. A lock without a name belongs to the default cluster.

## Cluster access

Every part of the controller reaches Unity through Cluster access.
The production transport runs commands, sends scripts, and transfers files through the configured SSH alias.
Campaign commands and transfers [share one connection](../../docs/guides/ssh-access.md#share-one-connection). For a cluster with a manual login, no command starts a login. See [ADR 0022](adr/0022-cluster-name-neutral-gpu-request-shared-connection.md).
Tests run the same protocols with local Bash and rsync.
The health route checks identity locally. The [SSH test](../../docs/guides/ssh-access.md) connects to Unity.

## Catalog

A bounded Slurm survey supplies the Catalog. The Worker refreshes it on the first pass with work. A monotonic timer limits further refreshes even after a failed survey.
The Worker loads one copy at the first placement of each pass. Wall time determines its age. A missing, unreadable, undated, or stale Catalog blocks new submissions. Reconciliation and retrieval continue.

## Data

The controller keeps these files under `$UNITY_HPC_DATA/controller/`.
See [state and backups](../../docs/reference/backend-campaigns.md#state-and-backups) before you move or restore them.

| Path | Contents |
|---|---|
| `backend.json` and `backend-catalog.json` | Operator settings and scratch lease proof, and the latest Catalog, respectively |
| `clusters/` | Settings, Catalog, and locks of each cluster other than the default one |
| `campaigns.db` | Campaign journal, bundle inventories, hardware locks, staging claims, and archive receipts |
| `bundle-objects/` | Immutable file bytes shared across experiment bundles |
| `campaigns/` | Retrieved files, checkpoints, local archives, and any [legacy archives](../../docs/guides/operate.md#import-and-retire-legacy-archives) |
| `asset-verifications/` | Local records of asset checks |
| `storage-index.db` | [Storage index](../../docs/reference/managed-campaign-storage.md#storage-index) for owned roots and quota pools |
| `events.jsonl` | Controller activity log, separate from campaign result events |

Each journal operation uses one SQLite transaction. Readers see a consistent snapshot. Acceptance verifies bundle objects before it commits references to them.
The separate [telemetry archive](../../docs/guides/operate.md#collect-telemetry) under `$UNITY_HPC_DATA` includes `summaries.db`, accounting records, and raw samples.

## Managed storage

[Managed storage](../../docs/reference/managed-campaign-storage.md) reserves scratch and result space at acceptance.
A Stager checks asset verification stamps. Each compute allocation checks the full digest.
The Worker checks the scratch lease against the task walltime before submission.
Archive threads preserve checkpoints, retrieve results, and publish them on the controller host or Google Drive. Task completion and Drive verification have separate receipts. A task can finish before Drive verification.
Another cluster has managed storage without a lease, and clusters with one file system can share the assets. See [ADR 0026](adr/0026-managed-storage-on-each-cluster.md).
A cluster without managed storage uses only the last step: the Worker collects the results, and the archive thread sends them to the Drive of the default cluster. See [ADR 0025](adr/0025-send-results-of-each-cluster-through-the-controller.md).

## Interfaces

The CLI and the controller's single loopback MCP endpoint use the same [HTTP routes](../../docs/reference/backend-campaigns.md#http-routes).
The [module map](../../controller/README.md) identifies the implementation of each operation.

## Scheduling limits

The Planner checks hardware, partition access, walltime, and known account and QOS limits.
Historical waits rank eligible partitions. Only Slurm decides when jobs start. Current controller ceilings apply across campaigns. Lower ceilings restrict new admissions and leave accepted jobs intact.
GPU allocations and step peaks cannot establish time-weighted utilization. Missing [measurements](../../docs/research/unity-backend-capabilities.md) stay unknown.
