# Portable backend campaigns

The controller accepts frozen source bundles and task declarations.
It owns SSH, Slurm submission, durable attempts, and result retrieval.
Projects do not register a directory or maintain a Unity ledger.
Their runner directory contains the hardware adapter.

GPU resources may set `gpu_request_by_constraint: true` when Unity's submission
plugin rejects a typed GPU name present in the catalog. The constraint must then
contain the exact `gpu_type` feature. Slurm receives an untyped GPU count plus
that constraint; catalog matching, hardware locks, and device attestation still
use the declared exact type, name, and memory. Other GPU requests retain typed GRES.

### Accept several GPU models

Use `gpu_options` when the task gives a valid result on more than one GPU model. Slurm then starts the job on the first listed model that is free.

```json
"resources": {
  "gpu_count": 1,
  "gpu_options": [
    {"gpu_type": "l40s", "expected_gpu_name": "NVIDIA L40S", "expected_gpu_memory_mb": 46068},
    {"gpu_type": "a100", "feature": "a100-80g", "expected_gpu_name": "NVIDIA A100-SXM4-80GB", "expected_gpu_memory_mb": 81920}
  ],
  "cpus": 8, "memory_mb": 65536, "walltime_seconds": 14400,
  "partitions": ["gpu", "gpu-preempt", "gpu-highvram", "gpu-preempt-highvram"]
}
```

* `gpu_options` replaces `gpu_type`, `gpu_request_by_constraint` and the `expected_gpu` fields. List 1 to 32 models.
* `feature` is the node feature that selects the model. It defaults to `gpu_type`. Set it when one type covers different devices, such as two A100 memory sizes.
* All GPUs of one job are the same model. The job checks this, and the attestation file records which model it got.
* Include each partition that holds a listed model. The planner reports a partition as ineligible when one of its nodes has a listed and an unlisted model together.
* The model class covers the complete list. Record the attested model with each result, and keep paired comparisons on one device.

### Share one work list between jobs

Set `"work_pool": true` on the campaign when its tasks are interchangeable workers for one list. Each task gets the same writable directory in `HPC_POOL_DIR`. The project keeps its list, claims and finished blocks there, and must make each block safe to run twice.

| Task outcome | Controller action |
|---|---|
| Exit 0 with the declared outputs | The campaign completes. Other tasks are cancelled. |
| Exit 75, time limit, preemption or node failure | A new attempt starts, up to `max_attempts`. |
| Any other exit | The task fails. Other tasks go on. |

A pool cannot use `depends_on`. `max_attempts` can be up to 100. Mix one large job with a short time limit and several small jobs: whichever starts first takes work, and a job that waits in the queue holds nothing back. [ADR 0020](adr/0020-gpu-options-and-work-pools.md) gives the design.

## Start and configure

Start the controller from this checkout:

```bash
scripts/hpc-controller --fg --no-tailscale
```

The default mode requires Python, SSH, rsync, and access to the configured cluster.
It has no dashboard and no project registration.

The controller listens on `127.0.0.1:8300`, and serves the agent tools at `http://127.0.0.1:8300/mcp`.
Keep that default: the plugin manifests name it, so every agent reaches the same server without configuration.
`UNITY_CONTROLLER` sets the HTTP client address when `--url` is absent.
The CLI also accepts the older `UNITY_CONTROLLER_URL` value as a fallback.
The controller resolves its data directory from `UNITY_HPC_DATA`.

Create a controller settings file:

```json
{
  "account": "pi_yourlab_umass_edu",
  "ssh_host": "unity",
  "ssh_identity": "~/.ssh/unity_cluster_ed25519",
  "remote_root": "/work/pi_yourlab_umass_edu/<user>/unity-controller",
  "allowed_partitions": ["gpu", "gpu-preempt"],
  "cpu_partitions": ["cpu", "cpu-preempt"],
  "qos": "normal",
  "mail_user": "you@umass.edu",
  "max_active_tasks": 32,
  "max_active_gpus": 16
}
```

Configure the backend, then collect its live catalog:

```bash
scripts/hpc-campaign configure backend.json
scripts/hpc-campaign probe
```

### Campaign storage placement

For scratch execution, separate personal and shared result quotas, pinned inputs and verified Drive transfers, use [managed campaign storage](managed-campaign-storage.md). It requires both `storage_bytes` and `result_bytes`. The private Drive layout also requires a stable `project_id`. Use `scripts/hpc-storage policy` or `GET` and `PATCH /api/v1/storage/policy` to [inspect and adjust numeric limits](managed-campaign-storage.md#edit-storage-limits-and-cleanup-delays). The optional [automatic scratch policy](managed-campaign-storage.md#automatic-scratch-allocation-and-release) allocates on submission and releases idle leases. The following ordered job locations apply when managed storage is disabled.

Set `storage_locations` in the backend settings to enable quota-aware placement for new campaigns. List locations in preference order. Keep the quota anchors and campaign roots inside the operator's owned directories.

```json
{
  "storage_locations": [
    {
      "path": "/work/pi_yourlab_umass_edu/your-user/unity-controller",
      "quota_anchor": "/work/pi_yourlab_umass_edu/your-user",
      "quota_pool": "lab-work",
      "headroom_bytes": 10737418240,
      "job_io": true
    }
  ]
}
```

Use one stable `quota_pool` and one `headroom_bytes` value for locations that share a quota. Mark a location with `job_io: false` to exclude it from placement. The operator's policy decides which roots hold campaign data.

Set `storage_bytes` on each new declaration that uses placement. Include the peak temporary upload, extracted bundle, task results, checkpoints, and logs. Acceptance checks available quota, headroom, and active reservations before recording the campaign. Read `spec.backend.remote_root` in the response to see the selected location. The selected root stays part of the accepted campaign across retries and configuration changes.

When no location fits, acceptance reports the capacity problem with HTTP 503. Submit the same declaration when space becomes available. A plan checks the declaration and hardware without reserving space or contacting Unity. To use a single fixed location, set `remote_root` and omit `storage_locations`. [Storage placement design](campaign-storage-placement.md)

### Job email notifications

`mail_user` sets the email recipient for every CPU and GPU job that this backend submits.
Slurm sends notifications for completion, cancellation, failure, time limits, and requeue events.
The controller adds `--mail-user` and `--mail-type=END,FAIL,TIME_LIMIT,REQUEUE` to each job script.
Slurm sends these emails even if the controller is offline.
See the [Slurm mail settings](https://slurm.schedmd.com/sbatch.html#OPT_mail-type).

Set the recipient through `PATCH /api/v1/backend` with `{"mail_user":"you@umass.edu"}`.
The controller saves this setting in its data directory under `controller/backend.json`.
The setting applies to new submissions and retries, including waiting tasks in existing campaigns.
Accepted campaigns retain their execution paths, resource requests, and scientific commands.

An empty `mail_user` disables notifications for future submissions.
New deployments default to an empty recipient.
This setting applies only to this controller deployment.
Other controllers retain their own mail settings.

Already submitted jobs retain the mail settings that Slurm accepted.
For those jobs, update only the notification fields with `scontrol update JobId=<id> MailUser=you@umass.edu MailType=END,FAIL,TIME_LIMIT,REQUEUE`.
Check each job ID against this controller's campaign journal before the update.
The update preserves the allocation and does not resubmit the job.

### Keep the service running

Install a named user service to keep this deployment separate from other controllers:

```bash
UNITY_HPC_DATA=/absolute/controller-data scripts/hpc-controller \
  --install-user-service --service-name unity-hpc-backend-refinement --no-tailscale
systemctl --user daemon-reload
systemctl --user enable --now unity-hpc-backend-refinement
```

Deploy a checkout to that unit with one command:

```bash
scripts/hpc-deploy unity-hpc-backend-refinement
```

It copies the checkout with rsync into a new folder under `~/.local/share/unity-hpc-releases/`, points `current` at it, sets the unit's `WorkingDirectory` to `current` in one drop-in (`release.conf`), restarts the unit, and waits for `/api/v1/health`.
The previous release stays; to roll back, point `current` at it and restart.
Do not add a drop-in per release: one later drop-in silently overrides the others.

Stop an existing foreground or background instance on that port before starting the unit.
The installer preserves the selected data directory, host, port, and Tailscale setting.
The default service uses the headless API and restarts after a process failure.
Choose a distinct service name to preserve an existing controller unit.

For the refinement deployment, `/absolute/controller-data` is:

```text
$HOME/.local/share/unity-hpc-backend-refinement
```

Read status and logs, or load changed controller code:

```bash
systemctl --user status unity-hpc-backend-refinement
journalctl --user -u unity-hpc-backend-refinement -f
systemctl --user restart unity-hpc-backend-refinement
```

The enabled user unit starts with the user's systemd session.
Starting it before login requires user lingering, configured by the machine administrator.
The refinement service is active and enabled on port 8300, with user lingering enabled.
Its migration preserved all 17 then-submitted job identities and attempt numbers.
The journal, immutable bundles, and artifact receipts remain under the selected data directory.
When you update the controller source, keep that directory.

The catalog records node features, GPU GRES, partition access, QOS, account limits, fairshare, and observation time.
The controller refreshes it at the first scheduling pass with work after a start, then every 15 minutes while campaigns need work, and when you call `POST /api/v1/backend/probe`.
An absent, unreadable, or stale catalog blocks new submissions. Stale means that its observation time is older than `catalog_max_age_seconds` (default 3600 seconds).
A failed or stale catalog does not stop accepted-job reconciliation or result retrieval.
Each scheduling pass reads the catalog at most once, at its first placement, and checks all its tasks against that copy; a refresh after that read applies from the next pass.

## Storage index

For several quotas use [the pool settings](managed-campaign-storage.md#operator-settings) in `storage_index.pools`. Group every owned root under the same quota in one pool. Existing root lists and history belong to the `pi` pool. Each pool reports its own readings, growth and warnings. Personal pools show bytes outside the measured roots. Only shared pools estimate other users' bytes by subtraction. Use `GET /api/v1/storage?pool=NAME`, `unity_storage` with `pool`, or `scripts/hpc-storage --pool NAME status` to select one. The reclaim POST accepts an optional `pool` in the body. Leave `apply` false to review the plan.

For a single shared quota set `storage_index` in the backend settings.

```json
{
  "storage_index": {
    "roots": ["/work/pi_yourlab_umass_edu/<user>"],
    "quota_path": "/work/pi_yourlab_umass_edu",
    "headroom_bytes": 161061273600,
    "classes": {
      "/work/pi_yourlab_umass_edu/<user>/project-runtime": "runtime",
      "/work/pi_yourlab_umass_edu/<user>/hf-cache": "model-cache"
    }
  }
}
```

List only directories you own. The scan never reads other users' folders: their use is the quota's used bytes minus the owned roots.
Other keys: `growth_limit_bytes` (warn when owned roots grow more in one day, default 50 GiB), `scan_hours` (default 24), `depth` (index rows below each root, default 3), `threads` (default 16), `reclaim_grace_hours` (zero by default for automatic scratch, otherwise 48), and `auto_reclaim` (default `false`).
The controller's remote root is always class `controller`. An item that no class names is `unclaimed`.

The controller reads each pool's quota with one `df` every 30 minutes. When the last scan is `scan_hours` old, it writes the scanner to `<remote_root>/storage-index/`, starts it detached on the login node with `nice`, and pulls the compressed result when it ends.
A scan of 3.2 million directories took 13.5 minutes with 32 threads; serial `du` did not finish in 25 minutes.

| Route | Answer |
|---|---|
| `GET /api/v1/storage` | Quota, owned and other users' bytes, classes, largest items, growth since the scan about a week before (a new item grows from zero and is marked `change: added`; `removed` lists items gone since then, and their bytes count against class growth), removable bytes, warnings, and a `summary` text |
| `GET /api/v1/storage?path=<folder>` | The indexed children of one folder |
| `POST /api/v1/storage/scan` | Start a scan now (202) |
| `POST /api/v1/storage/reclaim` | `{"apply": false}` lists unused source snapshots; `{"apply": true}` starts their removal (202) |

`scripts/hpc-storage` prints the same answers. `unity_doctor` and the `storage-warning` event report free space under `headroom_bytes`, fast growth, and an index older than three scan periods.

## Collect historical telemetry

The backend catalog and accounting archive use separate collection paths.
The catalog answers placement questions.
The archive retains sampled resources, job accounting, and accounting steps for later analysis.

Deploy only `cluster-intel/collector.sh` and `cluster-intel/collector_parse.py` to a controller-owned remote directory.
Use the configured SSH alias and identity.
For the refinement deployment, that directory is:

```text
/work/pi_yourlab_umass_edu/<user>/unity-controller/cluster-intel
```

Set the collector script executable and create its `telemetry/` subdirectory.
Keep its writer lock and high-water mark in the same remote directory.
Copy both files again after every change to either file, and compare their digests with the repository.
The collector keeps the scratch files of one sample on node-local `/tmp`, not in `$TMPDIR`; `UNITY_COLLECTOR_TMP` changes that directory.
On the Unity login node `$TMPDIR` is NFS, where a removal can fail with "Directory not empty".
A scratch or prune removal that fails writes a warning and does not fail the run.
Each deployment needs a separate directory and `session_name`.
This prevents collisions with other controllers' writer locks, tmux sessions, and completion markers.

Configure the controller through `PATCH /api/v1/telemetry/settings`:

```json
{
  "source": "unity:/work/pi_yourlab_umass_edu/<user>/unity-controller/cluster-intel/telemetry/",
  "ssh_host": "unity",
  "ssh_identity": "~/.ssh/unity_cluster_ed25519",
  "session_name": "unity-hpc-backend-v1",
  "script_mode": "once",
  "interval_minutes": 15,
  "schedule_enabled": false
}
```

Preserve the source's trailing slash for rsync.
Call `POST /api/v1/telemetry/script` with `{"mode":"once"}` for the first collection.
This runs one bounded sample, pulls the files, and updates local summaries under one local sync lock.
Read `GET /api/v1/telemetry` until `last_run.status` reports `ok`.

Enable `schedule_enabled` through the settings route if you need periodic cluster-wide snapshots.
With the example interval, the controller schedules one collection every 15 minutes.
Leave the schedule off if you only need the project usage report.
The remote shell closes after 22.5 idle minutes.
No resident collector runs on the login node.

The first sample queries accounting from the preceding 20 minutes.
Later samples resume from their successful high-water mark with a five-minute overlap.
Catch-up queries stop at seven days.
The run log reports older gaps.
The local archive keeps retrieved records after the controller prunes remote staging files.

Older accounting requires a separate bounded import from Slurm, subject to available history.
The schedule cannot reconstruct resource snapshots from before it started.

Query `GET /api/v1/telemetry/accounting` with `user`, `account`, `partition`, `gpu_type`, `since`, `until`, and bounded `limit` filters.
Accounting preserves requested resources, allocated resources, node lists, CPU measurements, and GPU step measurements when Slurm supplies them.
Missing measurements remain unknown.
GPU accounting peaks and multi-GPU sums do not represent continuous device usage.

Join accounting records to campaign attempts by `job_id` for experiment attribution.
The controller journal records that mapping before result transfer.
Opaque Slurm job names do not encode dataset or model metadata.
The frozen experiment manifest provides those scientific details.

## Review GPU job usage

Run `hpc-campaign usage /path/to/project` with the absolute `bundle.path` recorded in the campaign.
Agents can call `unity_project_usage` with the same `project_path`.
Use the [`get-feedback` skill](../skills/get-feedback/SKILL.md) to trace measurements to tasks and tune the project configuration for the next declaration.
The controller reads attempts across campaigns and retries for that path.
It queries Slurm in batches for their recorded job IDs and checks job identity before joining step measurements.
The report creates no telemetry archive writes.
Jobs submitted outside the controller have no journal entry that identifies their local project path.

The default window is 14 days. Use `--days` for a window from 1 to 90 days.
The controller selects attempts by their recorded job end time, or by attempt creation time when it has no recorded end.
Use `next_offset` to read the next page.
Each page summarizes finished GPU jobs and gives the number with both a request and a measurement for each metric.

- Runtime compares Slurm elapsed time with the walltime limit.
- RAM compares the highest reported step MaxRSS with requested RAM. MaxRSS may describe one task within a step.
- For single-GPU jobs, VRAM compares the highest reported Slurm step value with the declared device capacity.
- Multi-GPU Slurm values can combine devices. The report exposes their raw step high-water marks.
- When an attempt has retrieved GPU samples, the report includes each attested device's sampled compute mean, VRAM peak, and sample counts.
  The compute mean covers the available samples. Short jobs and gaps between samples can hide activity.

Use the reported requests, measurements, outcomes, and bundle digest to compare similar workloads.
Keep headroom for workload variability when reducing RAM or walltime.

Run `hpc-campaign unity-usage-report` or call `unity_gpu_usage_report` for the emailed report.
The email provides an account-wide comparison for its stated window. It contains no project paths or job IDs.
The controller fetches the latest matching message from the configured mailbox over TLS and preserves Unity's published percentages.

Set `UNITY_USAGE_IMAP_HOST`, `UNITY_USAGE_IMAP_USER`, and `UNITY_USAGE_IMAP_PASSWORD_FILE` in the controller service environment.
Give the password file owner-only permissions and supply a mailbox credential supported by your provider.
Set `UNITY_USAGE_IMAP_MAILBOX` to use a folder other than `INBOX`.
The controller opens the folder read-only and returns only the parsed report figures and date.

## Declare a campaign

The controller accepts JSON.
A project's runner can translate its portable YAML experiment into this declaration:

```json
{
  "schema_version": 1,
  "campaign_id": "formal-conjectures-small-a10080-v2",
  "bundle": {
    "path": "/absolute/path/to/prepared-bundle",
    "exclude": ["results", "artifacts", "data/cache"]
  },
  "max_concurrent": 4,
  "max_attempts": 2,
  "tasks": [
    {
      "task_id": "model-a-shard-00",
      "model_class": "small-reasoning-a10080-v2",
      "argv": ["bash", "runners/unity/task.sh", "--manifest", "manifest.json", "--task", "model-a-shard-00"],
      "env": {"TRACEBENCH_PYTHON": "/absolute/remote/environment/bin/python", "PYTHONPATH": "src"},
      "resources": {
        "gpu_type": "a100",
        "gpu_count": 1,
        "constraint": "a100-80g&sapphirerapids",
        "expected_gpu_name": "NVIDIA A100-SXM4-80GB",
        "expected_gpu_memory_mb": 81920,
        "gpu_memory_tolerance_mb": 0,
        "cpus": 8,
        "memory_mb": 65536,
        "walltime_seconds": 7200,
        "partitions": ["gpu", "gpu-preempt"]
      },
      "outputs": ["results.jsonl", "summary.json", "provenance.json"],
      "depends_on": []
    }
  ]
}
```

The bundle must contain the portable source and small input files. Declare large managed inputs separately.
`bundle.path` names an absolute directory readable on the controller host.
The controller reads and freezes that directory when it accepts the request.
This supports multiple repositories on the same host without project registration.
Clients on another machine must first stage their bundle on the controller host or a shared mount.
The current API has no bundle upload endpoint.

Remote clients can monitor campaigns and download results through HTTP.
Submission still requires the prepared bundle to be readable by the controller.

Large model caches and Python environments remain external runtime dependencies.
For [persistent Unity inputs](managed-campaign-storage.md#keep-inputs-on-unity), declare their names and SHA-256 pins. The controller supplies the paths. Unmanaged campaigns can pass external paths in the runner's environment.
The controller excludes `.git`, virtual environments, `.env`, key files, caches, and compiled Python files by default.
It rejects symlinks and bundles larger than 256 MiB.
The project can add exclusion patterns.

The current A100 profile uses 81,920 MiB, measured inside allocated jobs on `gpu014`, `gpu017`, and `gpu018`.
The previous 81,151 MiB value came from a historical assumption.
It did not come from an allocated-device probe for this campaign.
The corrected profile has a new class identity and zero memory tolerance.
Older declarations and hardware locks remain intact for audit.
The project runner and controller must use the same exact memory policy.

`outputs` declares required nonempty files relative to `HPC_OUTPUT_DIR`.
Directory names do not count as required files.
The controller retrieves those files, controller metadata, and attempt logs.
It does not retrieve unrelated task output trees.
Each artifact receipt contains its digest, size and download URL. A local path is optional.

The `files` list contains required experiment outputs.
The separate `controller_files` list contains retrieved GPU samples, hardware attestations, and attempt logs.
Download either list through its receipt's HTTP URL and check the digest.
Controller diagnostics remain optional and can include empty stderr logs.
They never satisfy a required experiment output.

Retrieved diagnostics remain available after a hardware failure, cancellation, or infrastructure retry.
The route rejects unrelated files, unobserved attempts, symlinks, and paths outside the task's result directory.

The task runs from the immutable source directory.
The controller supplies these environment values:

| Value | Meaning |
|---|---|
| `HPC_CAMPAIGN_ID` | Durable campaign identity |
| `HPC_TASK_ID` | Stable task identity |
| `HPC_ATTEMPT` | Durable attempt number |
| `HPC_OUTPUT_DIR` | Stable remote checkpoint and output directory |
| `HPC_HARDWARE_PROFILE_ID` | Scientific hardware class |
| `HPC_EXPECT_GPU_NAME` | Exact required GPU name |
| `HPC_EXPECT_GPU_MEMORY_MB` | Expected reported memory in MiB |

Callers cannot override `HPC_` environment values.
Argument values can contain `{output_dir}` and `{task_id}` placeholders.
CPU tasks use `gpu_count: 0` and omit GPU identity fields.
Dependencies release only after required files and hardware evidence pass the controller checks.

### Hardware attestation

Each job script carries the in-job check, `controller/attestation.py`, as a here-document on the standard input of `python3`.
It runs on the compute node before the scientific command and needs only the Python standard library.
It compares each assigned GPU with `expected_gpu_name`, with `expected_gpu_memory_mb` within `gpu_memory_tolerance_mb`, and with `expected_gpu_uuid` when one is declared.
On a MIG allocation it reads the memory of the allocated slice through NVML, not the memory of the parent board.
It writes `.controller/hardware-<attempt>.json` under `HPC_OUTPUT_DIR`; when a device differs, it exits with status 86 and the job ends before the scientific command.
After retrieval, the controller applies the same match rule to that file before it marks outputs complete.
The first accepted result binds the reported device name and memory to the model class.
`controller/hardware_class.py` owns the fingerprint, this match rule, the evidence file names, and the hardware lock rule.

## Submit and retrieve

Review placement, then submit the same request:

```bash
scripts/hpc-campaign plan request.json
scripts/hpc-campaign submit request.json
scripts/hpc-campaign watch formal-conjectures-small-a10080-v2
scripts/hpc-campaign queue formal-conjectures-small-a10080-v2
```

Plan creation does not SSH or submit work.
The plan shows catalog age, matching nodes, rejected partitions, limits, and historical wait estimates.
Wait estimates come from completed runs on that partition with the task's canonical GPU name (`RTX_8000` reads `rtx8000` history); `history.hardware` shows the name used.
The estimates describe previous workloads and can differ from this campaign.
The controller sends eligible work to Slurm immediately within its concurrency limits.

A repeated identical request returns the existing campaign.
A changed declaration or source under the same identity returns HTTP 409.
Campaign acceptance returns HTTP 202 before remote execution starts.
An invalid declaration returns HTTP 400. Storage that is not available now (quota, lease, placement, a managed asset source) returns HTTP 503 and reserves nothing.
Every error body has `ok: false`, the `error` text and the HTTP `status`, so MCP clients can branch on it.

| HTTP route | Operation |
|---|---|
| `GET/PATCH /api/v1/backend` | Read or edit controller settings |
| `POST /api/v1/backend/probe` | Refresh the live catalog |
| `POST /api/v1/campaigns/plan` | Check a declaration without submission |
| `GET /api/v1/campaigns` | Read one page of campaign summaries |
| `POST /api/v1/campaigns` | Accept a campaign |
| `GET /api/v1/campaigns/{id}` | Read tasks, attempts, evidence, and artifacts |
| `GET /api/v1/campaigns/{id}/state` | Read a campaign's ID and current state |
| `GET /api/v1/campaigns/{id}/queue` | Read cached job observations and task counts |
| `GET /api/v1/jobs` | Read one page of recorded Slurm job and task identities |
| `GET /api/v1/campaigns/{id}/results?after=0` | Read incremental events and result receipts |
| `GET /api/v1/results?project_id=...&after=0&limit=50` | List [recorded managed attempts](runner-contract.md#83-read-one-result-across-runs) for one project |
| `GET /api/v1/campaigns/{id}/artifacts?task_id=...&path=...` | Download a declared output, managed checkpoint or retrieved diagnostic. Add `project_id` and `attempt` to select a specific result. |
| `POST /api/v1/campaigns/{id}/cancel` | Cancel known jobs and fence waiting tasks |
| `GET /api/v1/telemetry/accounting` | Query local historical accounting |
| `GET /api/v1/usage/projects?project_path=...` | Read job usage for a recorded project bundle path. Optional filters are `days`, `limit`, and `offset`. |
| `GET /api/v1/usage/unity-report` | Fetch the account-wide emailed Unity GPU Usage Report |

### Reply contents

By default the plan's `bundle` and the accepted campaign's `spec.bundle_manifest` contain `sha256`, `size_bytes`, and `exclusions`.
This applies to HTTP, CLI, and MCP replies for plan, submit (including an identical resend), detail, and cancel.
The controller keeps the ordered source inventory. To inspect its `files` array, use `POST /api/v1/campaigns/plan?include_files=true` before submission or `GET /api/v1/campaigns/{id}?include_files=true` for the frozen copy.
These requests can return large responses. Task declarations, attempt records, result cursors, and artifact receipts are unchanged.
In managed mode the plan and campaign replies also contain `assets[]`: the name, kind, size and SHA-256 of each pinned asset, with no path. See the [runner contract](runner-contract.md).

The MCP tools request `?summary=true` on four HTTP routes.
For `GET /api/v1/backend` and `POST /api/v1/backend/probe`, `unity_backend` reports `catalog.observed_at`, `node_count`, and `partition_count` when a catalog exists.
For `POST /api/v1/campaigns/plan`, `unity_campaign_plan` reports `matching_node_count` for each candidate partition.
For `POST /api/v1/storage/reclaim`, `unity_storage` reports `kept_for_unfinished_campaigns_count`, the number of distinct bundle digests protected by unfinished campaigns.
Omit `summary` over HTTP to read the full catalog, the plan's `matching_nodes` names, or the `kept_for_unfinished_campaigns` digests.

The result cursor increases monotonically.
Clients persist `next_cursor` and resume with `after`.
Campaign listing responses also return `next_cursor`. Pass it as `after` and repeat the same filters.
Use `limit` from 1 to 100, and choose `state` for a campaign or `task_state` for its tasks.
`hpc-campaign list --limit 20 --task-state waiting` lists campaigns with waiting tasks.
The listing omits declarations. Use the detail route for one complete declaration.
The jobs listing has the same page limit and uses its own cursor.
The watcher prints new events and stays quiet while state remains unchanged.
Routine polls update stored measurements without adding duplicate events.
Changes to pending reasons, start hints, nodes, retry delays, and artifact transfers still produce events.

The `queue` command reads cached controller observations without SSH.
It reports live job state, pending reason, current nodes, observation time, and available Slurm start hints.
The live queue remains authoritative while Slurm lists the job.
Accounting supplies detailed measurements and terminal state after the job leaves the queue.
Slurm start hints can change.
Missing estimates remain unknown.

## Task and campaign states

| Task state | Meaning | Can become |
|---|---|---|
| `waiting` | Accepted, or backing off after an infrastructure failure. Waits for dependencies, `eligible_at`, and capacity | `submitting`, `blocked`, `cancelled` |
| `submitting` | Submission intent recorded; the Slurm call is in progress or was interrupted | `accepted`, `running`, `uncertain`, `rejected`, `fetching`, `cancelling` |
| `uncertain` | No proof of the submission outcome. Never resubmitted blindly | `accepted`, `running`, `fetching`, `cancelling` |
| `accepted` | Slurm holds the job, pending or in another non-running state | `running`, `fetching`, `cancelling` |
| `running` | Slurm reports `RUNNING` or `COMPLETING` | `accepted`, `fetching`, `cancelling` |
| `fetching` | Slurm ended the job; outputs are being retrieved within the transfer budget | `completed`, `failed`, `cancelled`, `waiting`; `accepted`, `running`, or `cancelling` if Slurm lists the job as live again |
| `cancelling` | Campaign cancellation asked Slurm to end the job | `fetching` |
| `completed` | Declared outputs and hardware evidence were retrieved | — |
| `failed` | Scheduler failure, missing outputs, invalid hardware evidence, or an exhausted retry or transfer budget | — |
| `rejected` | Slurm or the remote host refused the submission | — |
| `cancelled` | Cancelled before submission, or the job ended by cancellation | — |
| `blocked` | A dependency ended without `completed` | — |

A campaign is `accepted` until the first worker pass, then `running`, or `cancelling` after a cancel request.
It ends `completed` when every task is `completed`, `cancelled` when every task is `completed` or `cancelled`, and `failed` when every task has ended and any is `failed`, `rejected`, or `blocked`.

Each task transition adds a Result event whose kind is the new task state.
Each campaign transition adds an event without `task_id` whose kind is the new campaign state.
The kinds `accepted`, `running`, `cancelling`, `completed`, `failed`, and `cancelled` therefore occur at both levels.

## Failure and recovery

The controller commits a submission intent before SSH.
Each attempt has a unique Slurm job name and remote receipt.
Each attempt retains its latest scheduler observation and final controller state.
Infrastructure retries preserve the previous attempt's terminal Slurm outcome.
The next attempt starts with a new observation history.

An SSH interruption creates an uncertain state until Slurm proves the outcome.
The controller never retries an uncertain submission blindly.

`NODE_FAIL`, `PREEMPTED`, and `BOOT_FAIL` permit bounded automatic retries.
The default budget is two attempts.
Retries use the same hardware request and checkpoint directory.
Applications must resume checkpoints safely themselves.
`FAILED`, `OUT_OF_MEMORY`, and `TIMEOUT` finish the task without automatic compute retries.

Artifact transfer has a separate retry budget.
The default budget is five transfers with a delay between attempts.
A transfer failure never repeats compute.
Missing required files or hardware evidence prevent completion.
Controller completion means that the declared files exist and hardware evidence passes.
The project remains responsible for record counts, dataset identity, and scientific evaluation checks.

A failure that concerns a whole campaign appears in the campaign's `error` field.
`GET /api/v1/campaigns/{id}`, the campaign listing, and `hpc-campaign queue` show it.
The text starts with the Worker step that failed:

| Prefix | Step |
|---|---|
| `reconcile:` | Reading the campaign, asking Slurm, cancelling a live job, or recording what Slurm reported |
| `placement:` | Checking a task against the catalog raised an error |
| `stage:` | Uploading the source snapshot and assets |
| `admission:` | Other admission work, including recording a submission |

The Worker stops work on that campaign for the current pass and continues with the other campaigns.
The error clears when the same step next succeeds for that campaign.
After a failed upload the campaign waits before the next try: `retry_backoff_seconds`, doubled for each failure in a row, at most ten minutes. Meanwhile the campaign reply has `stage_backoff` with `failures`, `next_try_at`, and a `reason` from a fixed list. A scratch lease that is too short needs no such wait; the upload starts soon after you renew the lease.
A newer failure replaces an older one, and a campaign that ends keeps its last unresolved error.
Task problems, such as no eligible partition or a failed transfer, appear in the task's `error` instead.
The controller activity log (`GET /api/v1/events`) adds a `campaign-error` entry each time a campaign's error changes.

## State and backups

The local store lives under `$UNITY_HPC_DATA/controller/`:

```text
backend.json
backend-catalog.json
campaigns.db
bundle-objects/<prefix>/<file-sha256>
campaigns/<campaign>/results/<task>/
campaigns/<campaign>/archives/<task>/a<attempt>/
```

The SQLite database, bundle objects, and result files form one backup unit. Keep legacy archives for campaigns pending import or retirement.
The internal journal uses SQLite schema version 3.
The public campaign schema remains version 1.

Opening a version 1 journal restores recoverable observations for each current attempt. Opening a version 1 or 2 journal adds the storage schema. Follow the [storage migration guide](campaign-storage-migration.md) to import and retire existing source files.
Campaign reads use a snapshot and do not wait for the worker's writes.
Accepting a new campaign and cancelling one wait for the current Worker pass to finish.
A pass usually takes seconds. Uploads and Slurm queries run outside it. The retrieval of a large result from an unmanaged campaign can still hold it for minutes. A pass of more than a minute writes a `campaign-pass-slow` event to the activity log.
If a client gives up first, the controller still completes the request; resend the same declaration to read the accepted campaign.
Restart the controller after you restore `campaigns.db` from a backup.
Published results persist. New Drive campaigns discard temporary transfer files after verified publication.
Remote source snapshots and checkpoint directories also remain available.
The worker runs only while the controller process runs.

New requests freeze the backend settings they use.
Later settings changes do not relocate an accepted campaign.
The global task and GPU ceilings, and `max_concurrent_stagings`, use current controller settings on every scheduling pass.
Raising the task ceiling can admit CPU grading while the GPU ceiling stays fixed.
Lowering a ceiling blocks new admissions without cancelling accepted jobs.
Each campaign's own concurrency limit remains fixed.

The catalog provides conservative admission checks for known limits.
Slurm enforces shared account usage and policy that other cluster clients can change concurrently.

## Source reuse and delivery latency

Uploads run apart from the scheduling pass, at most `max_concurrent_stagings` at once (default 3, maximum 8). They start at acceptance, first ready first served, also while the task ceilings are full. The end of an upload starts a pass at once.
Each scheduling pass observes accepted jobs and retrieves finished outputs before admitting new work. It admits the oldest campaign first.
New admissions use the current `max_new_tasks_per_pass` and `admission_budget_seconds` settings.
Their defaults are four tasks and ten seconds.
The worker checks the time budget between operations.
The time that placement takes for a task does not count against that task.
An individual SSH operation can exceed that budget.

When a pass admits work and defers more eligible tasks, it starts another pass immediately.
The next pass observes existing jobs first.
Idle passes and full capacity use the normal polling interval.
An unsuccessful admission does not cause an immediate retry loop.

The remote controller reuses source snapshots by their frozen bundle manifest digest:

```text
<remote_root>/source-cache/<manifest-sha256>/source/
<remote_root>/source-cache/<manifest-sha256>/.controller-source-manifest-sha256
<remote_root>/source-cache/locks/<manifest-sha256>.lock
<remote_root>/campaigns/<campaign>/source -> <cached-source>
```

A separate lock protects publication for each digest.
Cold staging receives the archive in a private directory, checks its digest, and extracts the source.
The same remote command discards the upload, removes write permissions, and publishes the cache directory and campaign link atomically.
Metadata remains outside the source payload.
Warm staging requires the matching manifest marker and real cache directories.
Unexpected symlinks or mismatched markers stop staging and preserve existing files.

Existing campaign source directories continue to serve their accepted jobs.
The controller preserves those directories during upgrades.
It can reuse an interrupted legacy staging directory only when its archive marker matches exactly.
Cache reuse trusts the controller-owned, read-only snapshot after successful cold publication.
It does not reread every cached file on each admission.
This is an integrity boundary within the controller's Unix account, not isolation from that account's administrator.

The `source_staged` event records the manifest digest, source path, cache result, and elapsed staging time.
The Storage index reports snapshots that no unfinished campaign uses.
`hpc-storage reclaim` (or `unity_storage` with `action: reclaim`) lists them; with `--apply` (`apply: true`) the cluster removes each one under its staging lock, after it was unchanged for `reclaim_grace_hours`.
With `storage_index.auto_reclaim` set, the controller removes them after each scan.
Partial staging directories do not establish readiness.
Retain them for diagnosis or remove them manually after confirming no staging process uses them.

A measured batch on 2026-10-06 contained sixteen campaigns sharing 896 source files.
The previous worker staged the batch before its first job observation.
Submission receipts took 2.2–2.6 seconds, while first observations followed receipts by 94–498 seconds.
Eight completed tasks received controller completion events 73–287 seconds after Slurm completion.

The new pass order and source cache address these observed delays.
Since version 0.32.0 one Slurm query covers every active campaign, and uploads run apart from the pass. Retrieval of large results can still delay delivery in large active batches.
The raw controller latency record stays in the maintainer's local research notes; the capability assessment summarizes it.

The live CPU smoke staged a two-file, 686-byte bundle in 3.640 seconds cold and 1.230 seconds warm.
Both allocations returned the same cache path and exact file digests.
This small sample checks cache publication and reuse rather than representative large-bundle performance.
The raw deployment and smoke report stays in the maintainer's local research notes.

## External runtimes

Large pinned environments and caches can exceed the campaign bundle limit.
Keep those dependencies in a separate controller-owned remote directory.
Record their versions, source revisions, file digests, and relative symlink targets before transfer.
Archive large collections of small files to reduce transfer overhead.
Verify the archive digest before extraction.

Run extraction, full file verification, and compiler verification in a GPU-free campaign allocation.
Extract into a fresh directory and activate it after extraction succeeds.
Keep existing dependency files until the new runtime passes verification.
The example `examples/allocation-local-runtime/runtime_integrity.py` verifies the frozen manifest and every listed file or symlink.
The manifest itself must match its frozen digest.

File verification uses one worker by default.
`verify_tree(..., workers=1..8)` permits bounded parallel reads.
It checks every digest, preserves manifest order, and reports all mismatch counts.
Benchmark the worker count inside an allocation before enabling parallel reads on shared storage.
No measured speedup applies to untested worker counts.

An interrupted extraction can resume in its owned partial directory from the same pinned archive.
Check every listed file after resumption.
Repair interrupted files only from their matching archive members, then verify the complete tree again.
Bound repairs and retain mismatch evidence.
Reuse an existing runtime only after full verification passes.

Keep runtime verification evidence and canary outputs as required campaign artifacts.
Regenerate `launcher` paths after relocation.
Dependent evaluation tasks must wait for a successful canary.
Changing an accepted canary requires a new campaign identity and frozen bundle.

For allocation-local runtimes, a project can copy and pin the example helper `examples/allocation-local-runtime/node_runtime.py`.
The controller does not import or run it.
Its standalone bundle contains `node-runtime.py`, `runtime_integrity.py`, `lean-launcher.py`, `files.jsonl`, `runtime-lock.json`, and `archive-lock.json`.
The archive lock records exact source and Lean archive sizes and digests.

```bash
python execution/node-runtime.py --runtime-root /shared/controller/grading-runtime \
  --lock execution/runtime-lock.json --files execution/files.jsonl --output "$HPC_OUTPUT_DIR"
```

The helper checks the filesystem type and free capacity on the allocated node.
It requires a local disk filesystem and creates a private temporary directory.
It verifies both archives, extracts them, and checks the complete runtime before preparing relocated Lean paths.
The output includes the unchanged runtime lock, full verification, launcher environment, and staging measurements.
Use the same frozen helper for canary and grading allocations.

After saving results and provenance, remove only the owned temporary runtime:

```bash
python execution/node-runtime.py --cleanup-root /tmp/tracebench-runtime-OWNED
```

Cleanup requires the directory's owner and allocation marker to match the current process.
An allocation interrupted before cleanup can leave temporary files.
The retained staging artifact identifies that directory.
Never infer runtime readiness from successful transfer or extraction alone.

The formal-conjectures runtime measured this boundary on 2026-10-06.
Shared-storage extraction exhausted the first 30-minute allocation.
Resuming the owned partial directory took another 1,737 seconds before full verification began.

An independent local-disk allocation finished staging and all five unchanged canaries in 129 seconds.
It checked 126,548 entries covering 9.74 GB, with exact source and dependency revisions.
Local staging took 110.4 seconds.
Serial full verification took 34.7 seconds.
The real Mathlib canary passed in 7.4 seconds within its unchanged 60-second budget.

These observations used different nodes and cache states.
They identify shared-file access as a practical bottleneck without establishing a universal speedup.
File-digest wall time includes file opening, reading, and SHA processing.
Python CPU measurements exclude extraction subprocess CPU time.

To size future allocations, use step accounting and staging phases together.
The measured CPU canary reported a batch memory high-water mark of 13.93 GiB.
That observation does not establish memory needs for multiple concurrent proof checks.
The raw runtime and filesystem probe records stay in the maintainer's local research notes.
