# Unity HPC glossary

> Mirror of [`CONTEXT.md`](../../CONTEXT.md) — edit the canonical source outside `.superlinear/`.

## Campaigns

**Campaign**<br>
A collection of tasks with one durable identity for its declaration, experiment bundle, attempts, and results.<br>
_Avoid_: run, sweep, group, job

**Task**<br>
One scientific command with its resources, dependencies, and required outputs. Its identity and output directory persist across attempts.<br>
_Avoid_: experiment, unit, step

**Attempt**<br>
One recorded intent to submit a task and its scheduler outcome. An uncertain attempt may already have a Slurm job. A withdrawn attempt can never do any work.<br>
_Avoid_: retry, try, submission

**Task slot**<br>
The place of one task under the task, GPU, QOS, and account limits. The task holds it from its submission intent until its Slurm job ends.<br>
_Avoid_: active task

**Lifecycle**<br>
The rules for task transitions, attempt outcomes, and campaign state. An ordinary campaign needs all tasks to complete. A work pool needs one.<br>
_Avoid_: workflow, status, phase

**Work pool**<br>
A campaign whose interchangeable tasks share a project-owned list of work. The first completed task establishes success.<br>
_Avoid_: job array, queue, shards

**Experiment bundle**<br>
An immutable snapshot of code, configuration, and selected data. Its digest identifies an ordered inventory of paths, modes, sizes, and file digests.<br>
_Avoid_: repo, checkout, source tree

**Runner**<br>
The project directory that translates experiment definitions into campaign JSON and collects results through the controller.<br>
_Avoid_: dispatcher, scaffold, adapter script

**Declaration**<br>
The campaign JSON that specifies the bundle, tasks, resources, dependencies, and required outputs.<br>
_Avoid_: spec, manifest, config

## Hardware requests

**Model class**<br>
A scientific comparison group bound across campaigns to one hardware class on one cluster. It can specify one GPU model or a list of GPU options.<br>
_Avoid_: hardware profile, GPU type (that is only one field of the class)

**Hardware class / fingerprint**<br>
The GPU request and its constraints, including device count, accepted models, memory, features, and any node or UUID restrictions. The fingerprint identifies this combination.<br>
_Avoid_: partition, queue

**GPU options**<br>
A list of exact GPU models a task accepts. Slurm assigns a model from the list. The attestation records which one.<br>
_Avoid_: GPU fallback, any GPU

**Neutral request**<br>
A GPU count and a minimum GPU memory without any hardware name. The controller converts it to GPU options of the campaign's cluster.<br>
_Avoid_: generic request, any GPU

**Attestation**<br>
The record a job makes before the scientific command runs. It identifies the node, driver, and assigned GPUs by UUID, name, and memory.<br>
_Avoid_: probe, check

**Hardware**<br>
The device class in a task accounting record, such as `cpu`, `a100`, or `gpu:unspecified`.<br>
_Avoid_: queue, backend

## Controller and clients

**Controller**<br>
The local process that manages campaigns on the clusters after a client disconnects.<br>
_Avoid_: daemon, monitor, MCP server, plugin

**Plugin**<br>
The coding agent's skills and the address of the controller's MCP endpoint.<br>
_Avoid_: agent, marketplace plugin, dispatcher

**Catalog**<br>
A timestamped survey of nodes, partitions, access rules, QOS limits, and fairshare.<br>
_Avoid_: profile, recon, cluster config

**Planner**<br>
The read-only check of hardware fit, access, and resource limits that ranks compatible partitions.<br>
_Avoid_: scheduler (that is Slurm), dry run

**Worker**<br>
The controller thread that reconciles attempts, admits tasks, and retrieves unmanaged outputs. Archive threads retrieve managed results.<br>
_Avoid_: daemon, agent, watcher

**Stager**<br>
A controller thread that uploads the source and assets of one accepted campaign at a time.<br>
_Avoid_: uploader, staging worker

**Staging claim**<br>
A journal record that keeps storage reserved while an upload can still write on Unity, even after cancellation.<br>
_Avoid_: upload lock, lease

**Campaign journal**<br>
The durable record of campaigns, tasks, attempts, hardware locks, and result events.<br>
_Avoid_: store, state database

**Result event**<br>
A record of a task change or retrieved artifact. A cursor identifies the position in the event stream.<br>
_Avoid_: notification, message

## Cluster and telemetry

**Cluster**<br>
A Slurm system that the controller reaches through one SSH alias. The alias is the name of the cluster in a declaration.<br>
_Avoid_: backend, site

**Default cluster**<br>
The cluster that runs a campaign whose declaration names no cluster. Its settings are in the controller directory.<br>
_Avoid_: main cluster, Unity (that is only one possible default)

**Lane**<br>
The settings, limits, locks, and threads that serve one cluster. A lane waits for no other lane.<br>
_Avoid_: queue, backend, shard

**Manual login**<br>
An SSH login that needs a person. The controller uses it while it is open and never starts it.<br>
_Avoid_: interactive session

**Cluster access**<br>
The SSH identity, alias, agent, remote commands, and file transfers that every part of the controller uses to reach Unity.<br>
_Avoid_: connection, tunnel, SSH session

**Cluster session**<br>
A login-node tmux session for scheduled telemetry samples. It closes after a quiet period.<br>
_Avoid_: collector, daemon

**Telemetry archive**<br>
The local history of raw samples, accounting records, and daily summaries.<br>
_Avoid_: dashboard data, usage database

## Storage

**Storage index**<br>
The history of scans, item sizes, growth, and quota readings for the operator's owned roots on Unity.<br>
_Avoid_: disk report, du output

**Storage class**<br>
The purpose of an owned item, such as `controller`, `runtime`, `model-cache`, `dataset`, or `scratch`. An item without a class is unclaimed.<br>
_Avoid_: category, type

**Managed asset**<br>
A read-only file that a managed campaign identifies by name and SHA-256. It can contain an image, runtime, model, or dataset.<br>
_Avoid_: dependency, mount, input folder

**Retirement**<br>
The removal of an idle managed asset from Unity after verification of its private Drive copy.<br>
_Avoid_: eviction, cleanup, expiry

## Retired terms

Do not reintroduce these terms from the design that ADR 0009 replaced.

primitive, `ml` type, attached project, scaffold, `unityHPC/run.sh`, ledger, watcher, bootstrap hook,
reviewed plan, execution, purpose, analysis revision, workspace, dashboard.
