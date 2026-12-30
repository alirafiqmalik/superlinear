# Runner contract, schema 1: assets, bindings, errors and receipts

This page defines the contract between a project runner and the controller in [managed campaign storage](managed-campaign-storage.md) mode, extending the general [campaign contract](backend-campaigns.md). A project talks only to the controller endpoint and never runs SSH, file transfer, or Slurm commands directly, even as a fallback. [ADR 0016](../../.superlinear/architecture/adr/0016-pinned-assets-and-retryable-refusals.md) records the design decisions.

## 1. Declaration fields

| Field | Rule |
| --- | --- |
| `schema_version` | Integer `1`. |
| `campaign_id` | 1 to 101 characters (`A-Z`, `a-z`, `0-9`, `.`, `_`, `-`). Names one durable campaign. Use a new ID for new work. |
| `project_id` | Stable plain identifier, shared across all campaigns of one project. Required when Drive uses a private project layout, on each cluster. |
| `bundle.path` | Path of an existing local directory on the controller host, at most 256 MiB after exclusions. Use an absolute path. A relative path resolves against the controller working directory. Regular single-link files only. Symbolic links are rejected. |
| `bundle.exclude` | Optional list of exclusion patterns. Credential names are always excluded. |
| `storage_bytes` | Integer, at least the bundle size. Peak scratch writes for concurrent tasks and retries (extraction, logs, caches, working outputs, one temporary copy of the largest checkpoint), excluding assets (section 3.3). |
| `result_storage` | Optional `auto` (default), `gdrive`, or `local`. See [project result storage](managed-campaign-storage.md#project-result-storage). |
| `cluster` | Optional SSH alias of the configured cluster. Any other name gives HTTP 400. Send it only if the `capabilities` of the [health route](backend-campaigns.md#http-routes) list `cluster`. An older controller ignores it. |
| `result_bytes` | Positive integer. Sum of all retained attempt copies (outputs and checkpoints). |
| `assets` | Optional list of unique asset names matching `[A-Z][A-Z0-9_]{0,63}` in the operator catalog. |
| `asset_sha256` | Required when `assets` is nonempty. Map `{"NAME": "<64 lowercase hex digits>"}` matching `assets` exactly. |
| `max_concurrent`, `max_attempts` | Optional. Defaults `4` and `2`. Maximums `128` and `10` (`100` for `max_attempts` with `work_pool`). |
| `work_pool` | Optional boolean. Interchangeable tasks share `HPC_POOL_DIR` ([work pools](backend-campaigns.md#share-one-work-list-between-jobs)). |
| `tasks[].task_id` | Unique, same pattern as `campaign_id`. |
| `tasks[].argv` | Nonempty string list. Replaces `{output_dir}` and `{task_id}` before launch. |
| `tasks[].env` | Optional string map. Values are literal without variable expansion. `HPC_*` and controller-owned names (section 4.3) are rejected. |
| `tasks[].outputs` | Required nonempty list of relative file paths (section 5). |
| `tasks[].checkpoints` | Optional list of relative file paths. |
| `tasks[].container` | Optional. Must name a declared asset of kind `image`. |
| `tasks[].resources` | `gpu_count` `0` for CPU. `min_gpu_memory_mb` [lets the cluster choose the GPU](backend-campaigns.md#let-the-cluster-choose-the-gpu). `gpu_options` [accepts several GPU models](backend-campaigns.md#accept-several-gpu-models). `cpus`, `memory_mb`, `walltime_seconds`, `partitions`, and `qos` follow the [campaign contract](backend-campaigns.md#declare-a-campaign). |
| `tasks[].depends_on` | Orders tasks inside one campaign without sharing outputs. To feed outputs into a later campaign, retrieve, verify, and copy them into the later bundle. |

Unknown top-level keys are stored with the declaration and affect `request_hash` (section 7).

**Credential rules.** The controller rejects with HTTP 400 any key ending in `access_token`, `refresh_token`, `api_key`, `client_secret`, `password`, `private_key`, or `token` (such as `pad_token`). It also rejects any string containing `.secrets`, `client_secret.json`, `token.json`, `service-account.json`, or flags such as `--token` or `--api-key`, and any output or checkpoint matching a credential pattern (`credentials*.json`, `token_*.json`, `*.key`, `*.pem`, `.env`). Names such as `tokenizer.json` are allowed. Never put credentials in declarations, bundles, arguments, environment values, outputs, or logs.

**Other storage modes.** When `managed_storage` is empty, the controller rejects `assets`, `asset_sha256`, and `tasks[].container` with HTTP 400 at plan and acceptance.

## 2. Asset identifiers

- A managed asset is a regular file pinned by name, kind (`image`, `runtime`, `model`, or `dataset`), size, and SHA-256 under `managed_storage.assets`, using either a local `path` or `"source": "unity"`.
- A local catalog path must be absolute, without `..`, and outside credential directories. The project knows only the asset name and expected digest.
- Pack a directory as one file. With `"format": "squashfs"`, container mode mounts the image read-only as a directory and extracts nothing. Shell mode passes the image file path without mounting. Extract any other archive at run time into the per-attempt temporary directory and include its extracted size in `storage_bytes`.

## 3. Digest checks before submission

### 3.1 Expected digest (project pin)

1. Plan and acceptance resolve each name in the catalog. An unknown name returns 400.
2. A pin in `asset_sha256` that differs from the catalog digest returns **409 Conflict** with no placement, bundle publication, or reservation.
3. Missing, extra, or malformed keys in `asset_sha256` return 400.
4. Plan and campaign replies include path-free `assets[]` (section 8.1). Verify each `sha256` matches your pin. If a plan reply omits `assets[]`, the controller does not check pins, so stop before acceptance.

### 3.2 Source and cache verification

[Persistent Unity inputs](managed-campaign-storage.md#keep-inputs-on-unity) need no controller-host file. Planning checks the catalog offline. Acceptance verifies the Unity stamp and can restore a missing file from its pinned Drive backup. An unavailable or changed source returns 503 before reserving scratch. A Stager rechecks the stamp at staging, and each compute allocation hashes the file against its size and SHA-256 before running the task.

Local inputs must be single-link regular files matching the pinned size with no symlink components at plan and acceptance. Otherwise the controller returns 503. On a scratch miss, a Stager hashes the local file, uploads it to a private temporary file, verifies the upload, and renames it under the digest lock. On a scratch hit, staging can skip the full read ([ADR 0018](../../.superlinear/architecture/adr/0018-scratch-asset-verification.md)) when the read-only file matches both the controller record and Unity stamp. `source_staged` reports skipped digests in `scratch_assets_reused` separately from `cache_hit` for the bundle.

A staging failure stops submission with campaign error `stage: <detail>` and retries with [doubling backoff](backend-campaigns.md#failure-and-recovery) up to ten minutes (`stage_backoff` in campaign detail). A verification failure inside an allocation ends that attempt before the task command runs.

### 3.3 Incremental charge for assets (scratch)

- Acceptance checks scratch for `storage_bytes` plus each new local digest that must be uploaded. Persistent Unity assets add no scratch charge. Budget for any archive extraction.
- A digest already verified in the scratch cache or counted by another unfinished campaign on the same scratch root is not charged again. The charge ends when the campaign ends, while the cache file remains.
- If a credited cache file disappears before staging, staging rechecks scratch capacity and reserves its size before uploading again.

### 3.4 Protection of shared references

- The cache and lock directories are mode `0700`. Each cache file must be an operator-owned, single-link regular file with mode `0400`.
- Cache operations never follow symbolic links, and containers mount every asset read-only.
- Result reclamation removes only the selected result files of one reviewed attempt ([reclamation and rollback](managed-campaign-storage.md#reclamation-and-rollback)).

## 4. Runtime bindings

### 4.1 Values that every task gets

| Name | Value |
| --- | --- |
| `HPC_CAMPAIGN_ID` | Durable campaign identity. |
| `HPC_TASK_ID` | Stable task identity. |
| `HPC_ATTEMPT` | Durable attempt number. |
| `HPC_OUTPUT_DIR` | Output directory of the task, shared across all attempts of that task. |
| `HPC_HARDWARE_PROFILE_ID` | `model_class`, or `cpu` for a CPU task. |
| `HPC_EXPECT_GPU_NAME` | Exact required GPU name. Empty for CPU tasks and with `gpu_options`. |
| `HPC_EXPECT_GPU_MEMORY_MB` | Expected reported GPU memory in MiB. Empty for CPU tasks and with `gpu_options`. |
| `HPC_POOL_DIR` | With `work_pool`, one writable directory shared by all tasks and attempts of the campaign. |
| `HPC_ASSET_<NAME>` | Absolute path of the verified read-only cache file for each declared asset. For a squashfs asset, `/hpc-assets/<NAME>` in container mode, or the path of the image file in shell mode. |
| `HOME`, `TMPDIR`, `APPTAINER_TMPDIR`, `XDG_CONFIG_HOME`, `XDG_DATA_HOME`, `XDG_STATE_HOME`, `XDG_RUNTIME_DIR` | Per-attempt runtime directories on scratch (managed mode). |
| `XDG_CACHE_HOME`, `UV_CACHE_DIR`, `APPTAINER_CACHEDIR`, `VLLM_CACHE_ROOT`, `TRITON_CACHE_DIR`, `HF_HOME`, `HF_HUB_CACHE`, `HF_DATASETS_CACHE`, `TORCH_HOME` | `cache/<tool>` inside the per-attempt runtime directory (managed mode). |
| `{output_dir}`, `{task_id}` in `argv` | Replaced with `HPC_OUTPUT_DIR` and `HPC_TASK_ID`. |

The working directory is the staged source snapshot. Treat it as read-only and write only under `HPC_OUTPUT_DIR`, `HPC_POOL_DIR`, and the runtime directories. Read these paths from the environment instead of constructing them.

### 4.2 Shell mode (no `container`)

The job script runs with `--export=NIL`, exports the `PATH` of the compute node and the section 4.1 values, and runs `env -- <task.env> <argv>` with literal arguments. It uses the interpreter found on the compute node `PATH` (section 4.5).

### 4.3 Managed container mode (`container: "NAME"`)

```text
apptainer exec --containall --cleanenv --no-eval --no-mount home,cwd,hostfs,bind-paths
  --pwd <source> [--nv]
  --bind <source>:<source>:ro --bind <output>:<output>:rw --bind <runtime>:<runtime>:rw
  [--bind <pool>:<pool>:rw]
  --bind <each regular asset>:<same path>:ro
  [--bind <squashfs asset>:/hpc-assets/<NAME>:image-src=/]
  <image asset file> env -- <task.env> <controller values of 4.1> <argv>
```

Paths match inside and outside the container, and controller values come after `task.env` so they win. When `CUDA_VISIBLE_DEVICES` is set on the node, the script forwards it via `APPTAINERENV_CUDA_VISIBLE_DEVICES`. Non-reserved variables in `task.env` (such as `PYTHONPATH`, `PYTHONHASHSEED`, or `TOKENIZERS_PARALLELISM`) are literal and must reference mounted or image paths. The image's own `%environment` still applies. Do not launch nested containers or call SSH, file transfer, or Slurm commands.

**Controller-owned names (HTTP 400 in `task.env`).** All managed names in section 4.1, `TMP`, `TEMP`, `HF_TOKEN_PATH`, `HUGGINGFACE_HUB_CACHE`, `TRANSFORMERS_CACHE`, `PYTHONPYCACHEPREFIX`, `BASH_ENV`, `ENV`, `LD_PRELOAD`, `LD_LIBRARY_PATH`, `SINGULARITY_TMPDIR`, `GOOGLE_APPLICATION_CREDENTIALS`, `AWS_SHARED_CREDENTIALS_FILE`, and prefixes `APPTAINER`, `SINGULARITY`, `SBATCH_`, `SLURM_`. `HPC_*` is rejected in all modes.

### 4.4 Disposable caches

Runtime caches live under `runtime/<task_id>/<attempt>/` in the scratch campaign directory. They are not archived, count toward `storage_bytes` while unfinished, and stay until the scratch lease is released. Other tool caches default under `HOME` or `TMPDIR` on scratch. Do not point caches elsewhere.

### 4.5 Site checks before the first managed submission

Before the first managed run, verify four site behaviors: compute-node `PATH` under `--export=NIL` (`python3` for hardware attestation, task interpreter for shell mode, `apptainer` for container mode), container `PATH` after `--cleanenv` and `env --`, support for `apptainer exec --no-mount home,cwd,hostfs,bind-paths` and site binds, and read access through the symlinked `<source>` path and `--pwd` (including `Path(__file__).resolve()`).

## 5. Output paths

`outputs` and `checkpoints` are relative paths under `HPC_OUTPUT_DIR` with no absolute paths, `..`, `.controller/` prefix, credential names, or parent-child overlaps. Required outputs must be nonempty single-link regular files at attempt end. A missing output fails the task (`missing` in the receipt) without retrying. Checkpoints are optional. Write final outputs and checkpoints by atomic rename because retries share `HPC_OUTPUT_DIR`. `.controller/` belongs to the controller.

## 6. Errors that a caller branches on

| Result | Meaning | Caller action |
| --- | --- | --- |
| 202, `idempotent: false` | New campaign accepted. | Record section 8.2 evidence. |
| 200, `idempotent: true` | Identical resend. Returns the existing campaign unchanged with no new placement or submission. | Treat as success. |
| 400 | Invalid declaration (unknown asset, missing or extra pin, asset fields without managed storage, controller-owned variable, credential match). | Fix the declaration. Do not resend unchanged. |
| 404 | Unknown campaign on status, cancel, results, or artifact routes. | Report unknown campaign. Do not resubmit automatically. |
| 409 Conflict | Same `campaign_id` with different declaration or source, hardware class conflict, or catalog digest differs from `asset_sha256`. | Stop. Do not retry. Use a new ID or resolve the pin with the operator. |
| 503 | Temporarily unavailable (scratch lease, unknown or insufficient quota, no fitting result pool or ordered location, missing or wrong-size asset source). Nothing reserved. | Stop and report the reason. The operator decides when to retry the same file. |
| 500 | Controller fault. | Stop and report. A later identical resend is safe. |
| Connection failure | Controller unreachable. | Stop. Never fall back to direct cluster access. |

Error bodies use `{"ok": false, "error": "<text>", "status": <HTTP status>}`. MCP clients branch on `status`. Do not commit `error` strings to project repositories because they can include operator paths. After acceptance, Worker or Stager failures appear in `error` as `<step>: <text>` (`reconcile`, `placement`, `stage`, `scratch_lease`, or `admission`) while the controller retries on its own.

## 7. Request identity, resend, retry, cancellation, recovery

- **Request identity.** `request_hash` is the SHA-256 of canonical validated declaration JSON plus bundle SHA-256, including the resolved `bundle.path` and `asset_sha256`. An identical resend requires the same declaration, bundle content, and bundle path. Resolved catalog entries are excluded, so resending after a catalog change returns the original record.
- **Retry and GPU idle limit.** The controller retries automatically up to `max_attempts` after `NODE_FAIL`, `PREEMPTED`, or `BOOT_FAIL`. A `work_pool` task also continues after `TIMEOUT` and after exit 75. The controller ends a GPU job when all assigned GPUs stay at 0% use for `gpu_idle_limit_seconds` (default `1200`, exit 87, evidence `.controller/gpu-idle-<attempt>.json`). That task fails and does not retry. Setup time without GPU use and time without samples count. Setting `0` turns this off for new attempts. Application failures need a new `campaign_id`. Transfer retries never repeat compute.
- **Refused submission.** When a Slurm submit limit is full, the connection to the Slurm controller does not open, or the job script does not reach Unity, the task returns to `waiting` and the controller tries again. This uses nothing of `max_attempts`. Any other Slurm refusal ends the task as `rejected`.
- **Uncertain submission and recovery.** The controller journals submission intent before calling Slurm and reconciles after restart without submitting twice. Never create a new campaign while an attempt is uncertain. The controller withdraws an uncertain attempt when it can prove that its job never does any work, and the task then gets a new attempt. The withdrawn attempt stays in `attempts[]` as `cancelled` and uses nothing of `max_attempts`. There is no recover route. Read status or resend the identical declaration. Operator recovery of a protected result copy is a controller-host command outside this contract.
- **Cancellation.** Use `POST /api/v1/campaigns/<id>/cancel` or `unity_campaign_cancel` to cancel waiting tasks and stop live jobs through the controller.

## 8. Receipts and evidence

### 8.1 What the controller returns

| Location in `GET /api/v1/campaigns/<id>` | Fields |
| --- | --- |
| Top level | `id`, `state`, `request_hash`, `created_at`, `error`. |
| `assets[]` | Path-free `name`, `kind`, `size_bytes`, `sha256` in declaration order, frozen at acceptance. Also returned by plan, submit, cancel, and MCP status. |
| `spec.bundle_manifest` | `sha256`, `size_bytes`. |
| `spec.backend.assets[]` | Frozen operator `path` or `unity_root` and optional `cache_hit`. Keep private. |
| `tasks[]` | `attempt`, `state`, `job_name`, `granted` (the `granted` of the current attempt, or `null`), `shortened` (the first attempt that ended with `TIMEOUT` at a shorter limit that the controller granted, or `null`), and `artifacts` (`files[]`, `controller_files[]` with `path`, `size_bytes`, `sha256`, `download_url`, optional `local_path`, plus `missing[]`, `complete`, `attempt`, `job_id`, `hardware`). |
| `attempts[]` | `task_id`, `attempt`, `job_name`, `job_id`, `state`, `created_at`, `receipt`, `observation`. `receipt.granted` has the `walltime_seconds` and the `partitions` that the job requested. The intent writes it before the submission, so a `receipt` can have `granted` and no `outcome` yet. It is `null` for an attempt from before version 0.38.1. `observation.seen_at` is the first time that the controller saw the job run or end. |
| `stage_backoff` | `null`, or `failures`, `next_try_at` (UTC), and `reason` (`scratch capacity`, `upload timed out`, `asset verification failed`, `lease unavailable`, or `upload failed`). |
| `result_archives[]` | `task_id`, `attempt`, `state`, `staged_bytes`, `error`, `file_count`, `routes`, `direct_errors`. With `?include_files=true`, includes full `manifest` with hashes and Drive IDs. |

### 8.2 What the project stores

Store only these fields, in local ledgers and in committed files:

- `campaign_id`, `request_hash`, and `spec.bundle_manifest.sha256`.
- For each request: the action, its UTC time, the HTTP status or `unreachable`, the `idempotent` flag of a submit reply, and the campaign and task states.
- For each attempt: `task_id`, `attempt`, `job_name`, `state`, and `job_id` when present.
- For each asset: `name`, `kind`, `size_bytes`, and `sha256` from `assets[]`.
- For each output receipt: `path`, `size_bytes`, and `sha256`.

Do not store `spec.backend`, `local_path`, error texts, or Drive IDs. They contain operator settings.

### 8.3 Read one result across runs

List managed attempts with `GET /api/v1/results?project_id=retrieval-study`, `scripts/hpc-campaign project-results retrieval-study`, or `unity_project_results`. Follow `next_cursor` with `after` until null (`limit` 1 to 100, default 50). Restart from page one to see updates to earlier attempts. Each row reports `project_id`, `campaign_id`, `task_id`, `attempt`, `destination`, archive `state`, `recorded_at` (Unix seconds), and `files` (journal receipts only, with no live Drive check). Expect `local_verified` on local storage, `verified` on Drive, or `reclaimed` on either.

Read one output or declared checkpoint across Drive or local runs with URL-encoded query parameters:

```http
GET /api/v1/campaigns/run-1/artifacts?project_id=retrieval-study&task_id=evaluate&attempt=1&path=metrics.json
```

The controller verifies the bytes before streaming. Missing results or mismatched projects return 404, verification conflicts return 409, and pending or unreachable archives return 503 (retry delivery without resubmitting compute).

### 8.4 How the project verifies receipts

1. Download each file from `GET /api/v1/campaigns/<id>/artifacts?task_id=<task>&path=<path>`, which is the relative `download_url` in the receipt. Refuse any URL leaving the controller origin.
2. Verify downloaded byte size and SHA-256 against the receipt. Discard the file on mismatch.
3. Treat a task as complete only when `state` is `completed`, `artifacts.complete` is true, and `missing` is empty.
4. For multi-campaign pipelines, copy (never link) verified outputs into the next campaign's bundle and record their receipts as inputs.
