# Unity HPC

A headless controller between a project and Unity Slurm. It snapshots a source
bundle, places tasks on exact hardware, submits, reconciles, retries within a
budget, and retrieves declared outputs. It does not know what a project's
metrics mean.

## Language

**Campaign**:
A declared collection of tasks whose source bundle, configuration, attempts, and results share one durable identity.
The controller preserves this identity across restart and collection.
Resending an identical declaration returns the existing campaign.
_Avoid_: run, sweep, group, job

**Task**:
One declared scientific command, its resource request, dependencies, and required output files.
Retries preserve the task's identity and output directory.
_Avoid_: experiment, unit, step

**Attempt**:
One submission intention and its scheduler outcome for a task.
An uncertain attempt cannot establish that no job exists.
_Avoid_: retry, try, submission

**Lifecycle**:
The rules that move a task between its twelve states, record each attempt's outcome, and derive the campaign state from its tasks.
A task waits, is submitted, runs, is fetched, and ends `completed`, `failed`, `rejected`, `cancelled`, or `blocked`; an infrastructure failure can return it to waiting within the retry budget.
_Avoid_: workflow, status, phase

**Experiment bundle**:
An immutable snapshot of portable scientific code, configuration, and selected input data.
The controller records its digest before execution.
The digest identifies an ordered inventory of paths, modes, sizes, and file digests. Bundles can share identical file bytes.
_Avoid_: repo, checkout, source tree

**Runner**:
The one project directory that translates experiment YAML into a campaign declaration and collects declared results.
It is project-owned code. It never talks to Slurm.
_Avoid_: dispatcher, scaffold, adapter script

**Declaration**:
The campaign JSON a runner produces: bundle identity, tasks, resources, dependencies, and required outputs.
_Avoid_: spec, manifest, config

**Model class**:
A scientific comparison group locked to one GPU model, memory size, device count, and required node features.
The lock persists across campaigns. A new hardware regime needs a new class identity.
_Avoid_: hardware profile, GPU type (that is only one field of the class)

**Hardware class / fingerprint**:
The typed GRES, count, exact device name, expected memory, features, and optional node or UUID restrictions bound to a model class.
_Avoid_: partition, queue

**Attestation**:
The in-job record of the assigned GPU UUIDs, device name, reported memory, node, and driver, taken before the scientific command runs.
_Avoid_: probe, check

**Catalog**:
The controller's timestamped record of live nodes, partitions, access rules, QOS limits, and fairshare.
A stale catalog blocks new submissions. It never blocks reconciliation or retrieval.
`controller/catalog.py` owns it: it turns the survey (the bounded Slurm queries that the `probe` route and command start) into a Catalog, stores and reads `backend-catalog.json`, and decides freshness and when a refresh is due.
_Avoid_: profile, recon, cluster config

**Planner**:
The read-only check of a declaration against the catalog: hardware fit, access, ceilings, and ranked compatible partitions.
A plan never submits.
_Avoid_: scheduler (that is Slurm), dry run

**Worker**:
The controller thread that records submission intent, calls Slurm, observes state, retries infrastructure failures, and retrieves outputs.
It works in passes. A failure while it handles one campaign is recorded on that campaign, and the pass goes on with the others.
_Avoid_: daemon, agent, watcher

**Stager**:
A controller thread that uploads the source and assets of one accepted campaign at a time to Unity. Several run at once, apart from the Worker.
_Avoid_: uploader, staging worker

**Staging claim**:
The journal record of an upload that can still write on Unity. It keeps the campaign's storage reserved, also after a cancel.
_Avoid_: upload lock, lease

**Result event**:
One durable, cursor-addressed record of a task state change or retrieved artifact.
Clients resume from `next_cursor` without duplicates.
_Avoid_: notification, message

**Campaign journal**:
The controller's durable record of campaigns, tasks, attempts, hardware locks, and Result events.
A recorded transition is complete or absent. A submission intent is recorded before Slurm is called.
_Avoid_: store, state database

**Controller**:
The always-on local process that owns the campaign journal, hardware locks, scheduling requests, attempts, and result retrieval.
_Avoid_: daemon, monitor, MCP server, plugin

**Cluster session**:
A tmux session on the login node that the controller opens to run one scheduled telemetry sample.
It closes after a quiet period. It is not a resident collector.
_Avoid_: collector, daemon

**Cluster access**:
How the controller reaches the login node: one SSH alias and identity, the agent that holds the unlocked key, a bounded remote command, and file transfer.
The Worker, the Cluster session, and the telemetry pull reach the cluster only through it.
_Avoid_: connection, tunnel, SSH session

**Telemetry archive**:
The local `summaries.db`, enriched accounting records, and raw sampled days under `$UNITY_HPC_DATA`.
Allocation counts in it are not time-weighted utilization.
`lib/telemetry_archive.py` owns `summaries.db`: its schema, which rows belong to a day, and the reads that production uses. Rollup is its one other writer.
_Avoid_: dashboard data, usage database

**Hardware**:
A device class recorded on a finished task (`cpu`, `a100`, `gpu:unspecified`).
It is not a partition.
_Avoid_: queue, backend

**Plugin**:
The LLM-facing skills and the address of the controller's MCP endpoint. The controller serves every tool at `/mcp`; the plugin runs no process.
_Avoid_: agent, marketplace plugin, dispatcher

**Storage index**:
The controller's history of the owned roots on the cluster: scans, item sizes, growth, and quota readings in `storage-index.db`.
Questions about space are answered from it, not from a live walk.
_Avoid_: disk report, du output

**Managed asset**:
A named, pinned regular file on Unity or the controller host (an image, runtime, model, or dataset) that a managed campaign declares by name and SHA-256.
It stays under the home root first and the PI root second, and moves to Drive after a time without use. Every binding is read-only. A pin that differs from the catalog stops acceptance.
_Avoid_: dependency, mount, input folder

**Retirement**:
The move of a Managed asset from Unity to private Drive after no campaign used it for the asset idle time. The Drive copy is verified first. The next campaign that pins the asset restores it.
_Avoid_: eviction, cleanup, expiry

**Work pool**:
A campaign whose tasks are interchangeable workers for one project-owned list of work in a shared directory. The first completed task completes the campaign.
_Avoid_: job array, queue, shards

**GPU options**:
The list of exact GPU models that one task accepts. Slurm gives one of them, and the Attestation records which.
_Avoid_: GPU fallback, any GPU

**Storage class**:
What an owned item is for: `controller`, `runtime`, `model-cache`, `dataset`, or `scratch`. An item with no class is **unclaimed**.
The class decides the item's lifetime and who may remove it.
_Avoid_: category, type

## Retired terms

These terms named the project-side design that ADR 0009 replaced. Do not reintroduce them:
primitive, `ml` type, attached project, scaffold, `unityHPC/run.sh`, ledger, watcher, bootstrap hook,
reviewed plan, execution, purpose, analysis revision, workspace, dashboard.
