# Campaign reference

For installation, see the [quick start](../../README.md). For service and telemetry tasks, see [Operate the controller](../guides/operate.md).

## Declare a campaign

This schema 1 declaration requests one GPU in an unmanaged campaign.

```json
{
	"schema_version": 1,
	"campaign_id": "retrieval-study-v1",
	"bundle": {"path": "/absolute/prepared-bundle", "exclude": ["results", "data/cache"]},
	"max_concurrent": 4,
	"max_attempts": 2,
	"tasks": [{
		"task_id": "batch-01",
		"model_class": "retrieval-a100-80g",
		"argv": ["python3", "evaluate.py", "--out", "{output_dir}/scores.json"],
		"env": {"PYTHONPATH": "src"},
		"resources": {
			"gpu_count": 1, "gpu_type": "a100", "constraint": "a100-80g",
			"expected_gpu_name": "NVIDIA A100-SXM4-80GB",
			"expected_gpu_memory_mb": 81920, "gpu_memory_tolerance_mb": 0,
			"cpus": 8, "memory_mb": 65536, "walltime_seconds": 7200,
			"partitions": ["gpu", "gpu-preempt"]
		},
		"outputs": ["scores.json"],
		"depends_on": []
	}]
}
```

Campaign, task, and model class IDs match `[A-Za-z0-9][A-Za-z0-9_.-]{0,100}`.
Never put credentials in declarations, bundles, arguments, environment variables, logs, or shared storage.

| Field | Meaning |
|---|---|
| `campaign_id` | Durable identity of the declaration and experiment bundle |
| `cluster` | SSH alias of the cluster for this campaign. A name that is not [configured](../guides/clusters.md) fails. Default: the default cluster. |
| `bundle.path` | Existing directory on the controller host. Use an absolute path. Relative paths resolve against the controller's working directory. |
| `bundle.exclude` | Extra patterns for file and directory names or relative paths. Default `[]`. |
| `bundle.sha256` | Optional pin for the ordered inventory of paths, modes, sizes, and file digests |
| `storage_bytes` | With `storage_locations`, reserve at least the bundle size. Maximum 2⁶³ − 1 bytes. |
| `tasks` | 1 to 10000 tasks with unique `task_id` values |
| `max_concurrent` | [Task slots](../../.superlinear/agents/CONTEXT.md#campaigns) of this campaign, 1 to 128. Default 4. |
| `max_attempts` | Attempts per task, including the first, 1 to 10 or 1 to 100 for a work pool. Default 2. |
| `work_pool` | Whether tasks share a work list. Default `false`. |

Acceptance freezes the local directory. Default exclusions include Git metadata, virtual environments, key files, `.env`, and Python caches.
The remaining bundle must contain files, fit in 256 MiB, and contain no symlinks or hard links.
See the [runner contract](runner-contract.md#1-declaration-fields) for managed inputs, checkpoints, and result storage.
For a large external runtime, see the [allocation-local example](../../examples/allocation-local-runtime/README.md).

### Task fields

Each task runs from the immutable source directory. Its `argv` is a nonempty list of nonempty strings.
Arguments support `{task_id}` and `{output_dir}`. Optional `env` maps names to strings except for [reserved variables](runner-contract.md#41-values-that-every-task-gets).
List at least one required nonempty file in `outputs`. Paths must stay inside `HPC_OUTPUT_DIR`.
Optional `depends_on` lists task IDs in this campaign. Dependencies must form an acyclic graph and must complete before submission.

| Field under `resources` | Default | Accepted values |
|---|---|---|
| `cpus` | 4 | 1 to 1024 |
| `memory_mb` | 32768 | 1 to 4194304 |
| `walltime_seconds` | 3600 | 1 to 2592000 |
| `partitions` | Backend list | Partition names. The Planner excludes names outside the backend list. |
| `qos` | Backend QOS | Slurm identifier |
| `constraint` | Empty | Exact features joined with `&` |
| `nodelist` | Unrestricted | Slurm node list |
| `gpu_count` | 0 | 0 to 64 on one node |
| `min_gpu_memory_mb` | None | 1 to 1048576 MiB. Replaces all fields that name hardware. See [Let the cluster choose the GPU](#let-the-cluster-choose-the-gpu). |
| `gpu_type` | Required for one model | Exact Slurm GPU type |
| `expected_gpu_name` | Required for one model | Exact device name |
| `expected_gpu_memory_mb` | Required for one model | 1 to 1048576 MiB |
| `gpu_memory_tolerance_mb` | 1024 | 0 to 2048 MiB |
| `expected_gpu_uuid` | Unrestricted | Device identifier for a single model |
| `gpu_request_by_constraint` | `false` | If true, `constraint` must include the exact `gpu_type` feature. |

Omit GPU identity fields for CPU tasks. GPU tasks require a task-level `model_class`. Each new hardware fingerprint requires a new class ID across campaigns.
A single model uses typed GRES unless `gpu_request_by_constraint` selects an untyped count with the exact feature.
Use that option if Unity rejects a typed name that the catalog lists.

Before the command starts, the job checks the devices and writes `.controller/hardware-<attempt>.json` under `HPC_OUTPUT_DIR`.
For MIG, it checks slice memory. A mismatch causes exit 86. The controller rechecks the attestation after retrieval.
For one fixed model, the first valid retrieved attestation also binds the reported device name and memory.

## Let the cluster choose the GPU

State only what the task needs. This `resources` object names no hardware of one cluster, so each cluster can fit it.

```json
{"gpu_count": 1, "min_gpu_memory_mb": 40000, "cpus": 8, "memory_mb": 65536, "walltime_seconds": 7200}
```

At the plan and at acceptance, the controller adds the `gpu_options` of the campaign's cluster that have this memory. More models can give an earlier start, but Slurm decides.
The campaign keeps `min_gpu_memory_mb` and the added `gpu_options`. The attestation records the assigned model.

- Use this request only if each GPU with this memory gives a valid result.
- Compare with the memory that the device reports. An L4 with 24 GB reports 23034 MiB, and an L40S with 48 GB reports 46068 MiB.
- Do not add `gpu_type`, `gpu_options`, `expected_gpu_*`, `gpu_request_by_constraint`, `constraint`, `partitions`, `nodelist`, or `qos`.
- The model class binds the request and the cluster, and not the models. A later campaign with the same class can get other models. For paired comparisons, use one model.

The controller knows the x86 GPU models of Unity that finished jobs attested. For other models, set `gpu_models` in the [backend settings](#backend-settings).

## Accept several GPU models

Use `resources.gpu_options` only if each model gives a valid result. This example replaces the GPU fields in `resources`.

```json
{
	"gpu_count": 1,
	"gpu_options": [
		{"gpu_type": "l40s", "expected_gpu_name": "NVIDIA L40S", "expected_gpu_memory_mb": 46068},
		{"gpu_type": "a100", "feature": "a100-80g", "expected_gpu_name": "NVIDIA A100-SXM4-80GB", "expected_gpu_memory_mb": 81920}
	]
}
```

List 1 to 32 models with unique node features. Each `feature` defaults to `gpu_type`. Omit `gpu_type`, `expected_gpu_*`, and `gpu_request_by_constraint` outside the list.
Slurm receives an untyped count and a choice of features. List order gives no priority.
The Planner excludes a partition if a matching node also offers an unlisted GPU type.
For a cluster without such node features, set `feature` to `null` in each model. The job then has no feature constraint, and the Planner excludes each partition that has any unlisted GPU type.
The model class binds the list. All GPUs in a job must match one option. Record the attested model and keep paired comparisons on one model.

These estimates come from one measurement on one evening. The operator must measure again with `sbatch --test-only` for the intended request.

![Slurm estimated different waits for one and four GPUs as the model choice and QOS changed.](../assets/start-estimates.svg)

## Share one work list between jobs

Set `work_pool` to `true` for interchangeable tasks. Omit dependencies.
The project stores work, claims, and finished blocks in the shared writable `HPC_POOL_DIR`.
Make blocks safe to repeat. Exit 75 to continue in another attempt. Exit 0 with required outputs only when the list is complete.

![The first task to complete the shared list triggers cancellation of the other tasks.](../assets/work-pool.svg)

## Backend settings

`PATCH /api/v1/backend` replaces the supplied top-level keys in `$UNITY_HPC_DATA/controller/backend.json`.
These are the settings of the default cluster. With `?cluster=NAME`, the request adds or changes [another cluster](../guides/clusters.md), whose settings are in `clusters/NAME/backend.json`. Each cluster has its own values and limits.
Unknown keys fail validation. New means the controller freezes the value at acceptance.
Live means a change can affect an existing campaign. Lower limits leave submitted jobs intact.
An identifier starts with an ASCII letter or digit and can also contain dots, underscores, and hyphens.

| Key | Default | Range or meaning | Applies to |
|---|---|---|---|
| `ssh_host` | `unity` | SSH alias, identifier up to 64 characters. For another cluster it is always the name of the cluster. | New |
| `ssh_identity` | `""` | Single-line key path up to 512 characters. Empty uses telemetry identity or SSH config. | New |
| `manual_login` | `false` | Boolean. Each login to the cluster needs a person. The controller uses only an [open login](../guides/ssh-access.md#use-a-cluster-with-a-manual-login). | Live |
| `account` | `""` | Slurm identifier required for probe and acceptance | New |
| `remote_root` | `""` | Absolute owned directory without whitespace or parent traversal for fixed placement | New |
| `storage_locations` | `[]` | Ordered [locations](managed-campaign-storage.md#placement-without-managed-storage). Empty with managed storage. | New |
| `managed_storage` | `{}` | [Operator settings](managed-campaign-storage.md#operator-settings). Empty disables managed storage. | New placement, live lease and asset checks |
| `storage_index` | `{}` | [Index settings](managed-campaign-storage.md#storage-index). Default headroom 150 GiB. Keep `auto_reclaim` false with managed storage. | Live |
| `automatic_scratch` | `false` | Boolean. Requires [automatic scratch settings](managed-campaign-storage.md#automatic-scratch-allocation-and-release). | Live |
| `scratch_idle_seconds` | 0 | 0 to 2147483647. Zero adds no idle delay. | Live |
| `asset_idle_seconds` | 0 | 0 to 2147483647. Zero disables asset promotion and retirement. | Live |
| `automatic_reclaim` | `false` | Boolean. Remove eligible delivered results on Unity. | Live |
| `gpu_models` | `[]` | GPU models for [`min_gpu_memory_mb`](#let-the-cluster-choose-the-gpu), in the form of `gpu_options`. Empty uses the shipped Unity list. | New |
| `billing_units_per_hour` | 1 | 1 to 1000000. The Slurm billing units that the site counts as one hour of the allocation. | Live |
| `allowed_partitions` | `["gpu","gpu-preempt"]` | Nonempty list of GPU partition identifiers | New |
| `cpu_partitions` | `["cpu","cpu-preempt"]` | List of CPU partition identifiers. Empty refuses each task without a GPU. | New |
| `qos` | `normal` | Slurm identifier or empty | New |
| `allow_preemptible` | `true` | Boolean. Permit partitions with preemption. | New |
| `mail_user` | `""` | One address up to 254 characters or empty to disable mail | Live, next attempt |
| `sample_gpu_metrics` | `true` | Boolean. Save GPU samples every 30 seconds. | New |
| `gpu_idle_limit_seconds` | 1200 | 0 to 86400. Zero disables the idle limit. | Live, next attempt |
| `poll_seconds` | 30 | 15 to 3600 between idle passes | Live |
| `catalog_max_age_seconds` | 3600 | 60 to 86400 for placement | New |
| `max_active_tasks` | 32 | 1 to 128 task slots across campaigns | Live |
| `max_active_gpus` | 32 | 1 to 128 GPUs of the task slots across campaigns | Live |
| `max_new_tasks_per_pass` | 4 | 1 to 128 submission attempts | Live |
| `max_concurrent_stagings` | 3 | 1 to 8 simultaneous uploads | Live |
| `admission_budget_seconds` | 10 | 1 to 300, checked between operations | Live |
| `retry_backoff_seconds` | 60 | 1 to 86400 for the initial delay | New |
| `max_fetch_attempts` | 5 | 1 to 100 retrieval attempts | New |

For another cluster, `allowed_partitions`, `cpu_partitions`, and `gpu_models` have no default. Its `managed_storage` has [two locations and no lease](../guides/clusters.md#shared-models-datasets-and-containers). It does not accept `storage_index`, `automatic_scratch`, `automatic_reclaim`, or the idle delays.
Service overrides for the default cluster are `UNITY_ACCOUNT` for `account` and `UNITY_CONTROLLER_REMOTE_ROOT` for `remote_root`.
Automatic scratch defaults missing `storage_index.reclaim_grace_hours` and `managed_storage.drive.retention_seconds` to zero.
The [catalog](../../.superlinear/architecture/ARCHITECTURE.md#catalog) refreshes every 15 minutes during work. A missing or stale catalog blocks only new submissions.

## Submit and retrieve

```sh
scripts/hpc-campaign plan request.json
scripts/hpc-campaign submit request.json
scripts/hpc-campaign watch retrieval-study-v1
scripts/hpc-campaign queue retrieval-study-v1
```

The local plan shows eligible nodes, rejection reasons, limits, and historical waits without SSH or submission. Slurm decides when jobs start.
Submit the same request only after the user authorizes the experiment.

| HTTP status | Meaning and action |
|---|---|
| 202 | The controller accepted a new campaign. Track it by ID. |
| 200 | An identical resend returned the existing campaign. After a lost reply, resend the same declaration with unchanged source. |
| 400 | Correct the invalid declaration. |
| 409 | Stop. Check the declaration, bundle digest, and model class lock for a conflict. |
| 503 | Storage, a lease, or an asset source is unavailable. No reservation was made. Report the error and let the operator decide. |

Never bypass the controller to submit directly. API errors include `ok: false`, `error`, and `status`.
The queue caches observations and start hints. Live queue data takes precedence over accounting until the job leaves the queue.

Save each `next_cursor` and resume with `after` on the same route with the same filters.
Result events start after cursor 0. Download artifacts through receipt URLs in `files` and `controller_files`. Verify sizes and SHA-256 digests.
The project checks scientific results. See [receipts and evidence](runner-contract.md#8-receipts-and-evidence).

## Remaining hours

Some sites give an account a number of hours. The controller reads the limit, the used hours, and the hours that running jobs reserve from Slurm with each catalog refresh.
`GET /api/v1/allocations` and the `hpc_allocations` tool show them. A cluster without a limit has `remaining_hours` -1 and is not in the default reply. `null` means that Slurm did not report the limits.

If Slurm limits `billing`, set `billing_units_per_hour` to the units of one hour at your site, and compare `remaining_hours` with the tool of the site.
The plan then shows `maximum_charge_hours` for each partition and for the campaign: one attempt of each task that uses its whole time limit. The price includes CPUs and memory, because some sites charge the largest part of a request and others charge the sum.

The controller never refuses a campaign because of the remaining hours. When a job does not fit:

1. It goes only to the partitions where its time limit fits.
2. If there are none, it gets a shorter time limit from at least five earlier runs of the same model class. If it reaches this limit, the next attempt has the declared limit and uses nothing of `max_attempts`. A lower limit that Slurm sets uses up attempts.
3. Otherwise only this task stays `waiting`. Its `error` gives the missing hours and the time limits that fit now. The task starts by itself when enough hours are free.

See [ADR 0024](../../.superlinear/architecture/adr/0024-fit-jobs-to-the-remaining-hours.md).

## HTTP routes

The backend routes accept `cluster=NAME` for a cluster other than the default one. Other routes refuse it. A campaign names its cluster in the declaration.
Keep the service on loopback. The CLI uses `--url`, then `UNITY_CONTROLLER`, then `UNITY_CONTROLLER_URL`, then `http://127.0.0.1:8300`.

| Method | Path | Operation |
|---|---|---|
| GET | `/` | Service and route links |
| POST | `/mcp` | MCP requests and notifications. GET returns 405. |
| GET | `/api/v1/health` | Version, capabilities, local SSH identity state, and the login state of each cluster |
| GET | `/api/v1/events` | Recent controller activity, default `limit=50` |
| GET, PATCH | `/api/v1/backend` | Read settings, catalog, and the names of the clusters, or edit settings |
| POST | `/api/v1/backend/probe` | Refresh the catalog |
| GET | `/api/v1/allocations` | [Remaining hours](#remaining-hours) of each cluster. `all=true` includes clusters without a limit. `refresh=true` asks Slurm now. |
| POST | `/api/v1/campaigns/plan` | Check a declaration |
| GET, POST | `/api/v1/campaigns` | List summaries by `state` or `task_state`, or accept a declaration |
| GET | `/api/v1/campaigns/{id}` | Declaration, tasks, attempts, and receipts |
| GET | `/api/v1/campaigns/{id}/state` | Campaign ID and state |
| GET | `/api/v1/campaigns/{id}/queue` | Cached observations and task counts |
| GET | `/api/v1/campaigns/{id}/results` | Result events, default `limit=100`, maximum 1000 |
| GET | `/api/v1/campaigns/{id}/artifacts` | Download by `task_id` and `path`. Add `project_id` and `attempt` for a specific managed result. |
| POST | `/api/v1/campaigns/{id}/cancel` | Cancel known jobs and prevent new attempts |
| POST | `/api/v1/campaigns/{id}/close-uncertain` | Withdraw one uncertain attempt. Send `task_id`, `attempt`, `operator`, and `reason`. |
| GET | `/api/v1/jobs` | Recorded job and task IDs |
| GET | `/api/v1/results` | Managed attempts for `project_id` |
| GET | `/api/v1/storage` | [Configured quota pools](../guides/clusters.md#check-storage-quotas) and the default cluster's Storage index. Filter by `pool` or inspect an indexed `path`. |
| GET, PATCH | `/api/v1/storage/policy` | Read or edit limits and cleanup delays |
| POST | `/api/v1/storage/scan` | Request an owned-root scan |
| POST | `/api/v1/storage/reclaim` | Preview snapshot removal. Show the plan and obtain approval before `apply: true`. |
| GET | `/api/v1/telemetry` | Collection status and recent runs |
| GET | `/api/v1/telemetry/accounting` | Query local accounting |
| POST | `/api/v1/telemetry/script` | Start collection and retrieval |
| POST | `/api/v1/telemetry/session` | Close the cluster session with `{"action":"close"}` |
| POST | `/api/v1/telemetry/sync` | Start retrieval |
| PATCH | `/api/v1/telemetry/settings` | Edit collection settings |
| POST | `/api/v1/telemetry/ssh-test` | Test remote access |
| POST | `/api/v1/telemetry/ssh-unlock` | Unlock the SSH key |
| GET | `/api/v1/usage/projects` | Usage for `project_path` with `days`, `offset`, and `limit` |
| GET | `/api/v1/usage/unity-report` | Latest account report by email |
| Any | `/api/v1/projects*`, `/api/v1/jobs/delete*` | HTTP 410 for both prefixes |
| Any | `/api/v1/cluster`, `/api/v1/cluster/*` | HTTP 410 including queue and usage |

Campaign, job, and project result listings accept `limit` from 1 to 100, default 50.
Use `include_files=true` on plan or campaign detail for the full bundle inventory.
Use `summary=true` on backend reads, probe, plan, or reclaim for counts in place of large lists.

## Task and campaign states

![A task returns to waiting when Slurm holds no job for it, when the controller withdraws an uncertain attempt, or after an infrastructure failure.](../assets/task-states.svg)

| Task state | Meaning |
|---|---|
| `waiting` | Waiting for dependencies, retry delay, staging, capacity, or hours of the allocation |
| `submitting` | The controller recorded intent before the Slurm call |
| `uncertain` | No proof of the submission outcome. The controller checks the attempt and resolves it. |
| `accepted` | Slurm holds the job outside a running state |
| `running` | Slurm reports RUNNING or COMPLETING |
| `fetching` | The job ended and its task slot is free. The controller collects evidence. |
| `cancelling` | The controller requested cancellation of a live job |
| `completed` | The job succeeded and required outputs and attestation passed checks |
| `failed` | The job or evidence failed, or the retry or transfer budget ran out |
| `rejected` | Slurm refused the job, and a new try would not help |
| `cancelled` | The controller stopped a waiting task or observed cancellation |
| `blocked` | A dependency ended without completing |

A campaign starts `accepted`, becomes `running` while work remains, and enters `cancelling` on cancellation.
Once all tasks end, the campaign is `completed` if all completed or if one work pool task completed.
Otherwise it is `cancelled` if each task completed or was cancelled, and `failed` in all other cases.
State events use the new state as their kind. Only task events have a `task_id`.

## Failure and recovery

The controller reconciles interrupted submissions by unique job name in the Slurm queue and accounting records. An ambiguous `sbatch` communication error leaves the attempt uncertain. After other submission errors, an empty queue allows the shell to try to set the withdrawal marker. The shell records rejection only if it sets the marker first. Accounting can show an ended job on a later pass, when the controller can collect its result.
Never submit the work of an uncertain attempt yourself. Do not create a new campaign while an attempt is uncertain. The controller resolves the attempt.

When Slurm shows no job for an uncertain attempt, the controller looks for proof on Unity 10 minutes after the submission, and then every 10 minutes:

| Found on Unity | Result |
|---|---|
| A submission receipt | The attempt is `accepted` with the job ID from the receipt. |
| A submission command that still runs, or a job that started | The attempt stays `uncertain`. |
| Neither | The controller withdraws the attempt. The task returns to `waiting` and gets a new attempt. In a cancelled campaign the task becomes `cancelled`. |

If Slurm creates the job of a withdrawn attempt later, that job ends with exit 1 before it runs the command.
Until it starts, that job uses one place under the Slurm submit limits.
The withdrawn attempt stays in `attempts` as `cancelled`. It uses nothing of `max_attempts`.
The controller cannot withdraw an attempt that a version before 0.33.0 submitted. The task's `error` says so. Look for its `job_name` in Slurm.

An operator can close one uncertain attempt before the next automatic check. Give the current attempt number, an operator name of up to 100 characters, and a reason of up to 500 characters. Control characters are invalid.

```sh
scripts/hpc-campaign close-uncertain CAMPAIGN TASK ATTEMPT --operator OPERATOR --reason 'Reviewed the lost submission'
```

The command checks the queue and accounting under the submission receipt lock. A Slurm record, a receipt, a started job, or a failed check prevents closure. If the attempt is withdrawn, the journal records the operator and reason in an `uncertain_closed` event.

The Worker sends the script on standard input to the command that runs `sbatch` under the receipt lock. The command verifies the script length before it runs `sbatch`.
A full Slurm submit limit, a connection to the Slurm controller that never opened, an explicit script-write failure, or a confirmed SSH failure before login lets the controller retry.
SSH diagnostics for DNS, TCP connect, and banner exchange failures can establish that the command never started. A bare close, reset, or timeout diagnostic or a multiplexed session error keeps the attempt uncertain.
After a confirmed refusal, the task returns to `waiting` with the failure in its `error`. The controller tries again after `retry_backoff_seconds` (60 seconds by default).
The refused attempt stays in `attempts` as `rejected` until the next try replaces it. It uses nothing of `max_attempts`.

After collection, `NODE_FAIL`, `PREEMPTED`, and `BOOT_FAIL` permit another attempt within the budget.
The delay doubles after each infrastructure failure. A work pool uses a constant delay and also continues after `TIMEOUT` or exit 75.
Retries keep the hardware request and output directory. The command must resume checkpoints safely.
Other application failures and out-of-memory errors end the task. Transfer retries never repeat compute.

The controller ends a job when all its GPUs stay at 0% use for `gpu_idle_limit_seconds`, by default 1200 seconds.
Command setup and time without samples count. A positive sample resets the timer. The task fails without retry. Check exit 87 and `.controller/gpu-idle-<attempt>.json`.
Set the limit to 0 to disable it for new attempts. Disabling saved samples leaves the idle check active.

Campaign detail, listings, and `hpc-campaign queue` show the campaign's `error`. Check the task's `error` for individual failures.

| Prefix | Failed operation |
|---|---|
| `reconcile:` | Read the campaign, observe or cancel jobs, or record observations |
| `placement:` | Check the task against the catalog |
| `stage:` | Check the lease before upload or stage the source and assets |
| `scratch_lease:` | Confirm that the scratch lease covers the job before submission |
| `admission:` | Admit a task, including recording submission intent |

While a [manual login](../guides/ssh-access.md#use-a-cluster-with-a-manual-login) is closed, the campaigns of that cluster wait and use up no attempt. The activity log records `cluster-login`.
When the controller cannot read one job, the other active tasks of the campaign still advance, and the campaign submits no new task until the error clears. When `scancel` fails, the cancel request stays recorded and the next pass sends it again.
The activity log records changes as `campaign-error`. A new error replaces the previous one. Success at the same step clears it. Terminal campaigns retain unresolved errors.
After an upload failure, `stage_backoff` reports `failures`, `reason`, and `next_try_at`. Delays double up to 600 seconds. A short lease alone adds no delay.

## State and backups

Stop the controller before changing local data. Under `$UNITY_HPC_DATA/controller/`, back up **these five entries together**.

| Entry | Contents |
|---|---|
| `backend.json` | Settings, automatic lease token, and proof |
| `clusters/` | Settings and catalog of each other cluster |
| `campaigns.db` | Consistent SQLite copy of the campaign journal |
| `bundle-objects/` | Immutable file bytes by digest |
| `campaigns/` | Each campaign's `results/`, `archives/`, `checkpoints/`, and any legacy source archives |

A local archive can be the only copy. See [legacy archive import](../guides/operate.md#import-and-retire-legacy-archives) before removal. Restart the controller after a journal restore.
The same directory holds `backend-catalog.json`, `storage-index.db`, `events.jsonl`, and rebuildable `asset-verifications/`.

## Source reuse and delivery latency

Under the selected remote root, `campaigns/<id>/source` links to `source-cache/<manifest-sha256>/source/`.
The parent holds `.controller-source-manifest-sha256`. The lock is `source-cache/locks/<manifest-sha256>.lock`.
Reuse trusts the read-only snapshot and marker without hashing every file again.
The `source_staged` event reports the digest, path, cache result, and elapsed time. See [staging](../../.superlinear/architecture/ARCHITECTURE.md#staging).
Use the [Storage index](managed-campaign-storage.md#storage-index) for space questions. Work only under owned roots. Never scan, change, or delete another user's files.
