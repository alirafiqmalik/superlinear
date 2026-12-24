# Runner contract, schema 1: assets, bindings, errors and receipts

This page is the contract between a project runner and the controller in [managed campaign storage](managed-campaign-storage.md) mode. It adds to the general [campaign contract](backend-campaigns.md). A project talks only to the one controller endpoint. It never uses SSH, file transfer or Slurm commands directly, also not as a fallback. [ADR 0016](adr/0016-pinned-assets-and-retryable-refusals.md) records the decisions.

## 1. Declaration fields

| Field | Rule |
| --- | --- |
| `schema_version` | Integer `1`. |
| `campaign_id` | 1 to 101 characters: letters, digits, `.`, `_`, `-`. It names one durable execution. Use a new ID for new work. |
| `project_id` | Stable plain identifier. Use the same value for all campaigns of a project. Always send it. The controller requires it when the Drive policy uses a private project layout. |
| `bundle.path` | Absolute path of an existing local directory on the controller host, at most 256 MiB after exclusions. Each file must be a regular file with one link. Symbolic links are rejected. Copy files into a bundle; never link them. |
| `bundle.exclude` | Optional list of patterns. Credential names are always excluded. |
| `storage_bytes` | Integer, at least the bundle size. Peak scratch writes for all concurrent tasks and retries: extraction, logs, caches, working outputs, one temporary copy of the largest checkpoint. It does not include assets (section 3.3). |
| `result_storage` | Optional `auto` (default), `gdrive` or `local`. See [project result storage](managed-campaign-storage.md#project-result-storage). |
| `result_bytes` | Integer, more than 0. The sum of all retained attempt copies (outputs and checkpoints). |
| `assets` | Optional list of unique asset names, pattern `[A-Z][A-Z0-9_]{0,63}`. Each name must exist in the operator catalog. |
| `asset_sha256` | Required when `assets` is not empty: a map `{"NAME": "<64 lowercase hex digits>"}` with exactly one key for each name in `assets`. |
| `max_concurrent`, `max_attempts` | Optional. Defaults 4 and 2. Maximum 128 and 10. With `work_pool`, the maximum for `max_attempts` is 100. |
| `work_pool` | Optional boolean. The tasks are interchangeable and share `HPC_POOL_DIR` ([work pools](backend-campaigns.md#share-one-work-list-between-jobs)). |
| `tasks[].task_id` | Unique, same pattern as `campaign_id`. |
| `tasks[].argv` | Nonempty list of strings. The controller replaces `{output_dir}` and `{task_id}` before launch. |
| `tasks[].env` | Optional map of string values. The values are literal: the controller quotes them and does not expand variables in them. Names `HPC_*` are always rejected. The controller-owned names of section 4.3 are also rejected. |
| `tasks[].outputs` | Required, nonempty list of relative file paths (section 5). |
| `tasks[].checkpoints` | Optional list of relative file paths. |
| `tasks[].container` | Optional. It must name a declared asset of kind `image`. |
| `tasks[].resources` | `gpu_count` 0 for CPU. `gpu_options` [accepts several GPU models](backend-campaigns.md#accept-several-gpu-models). `cpus`, `memory_mb`, `walltime_seconds`, `partitions` and `qos` as in the [campaign contract](backend-campaigns.md#declare-a-campaign). |
| `tasks[].depends_on` | Orders tasks in one campaign. It gives no access to the outputs of another task. To use the outputs of one campaign in a later campaign, retrieve and verify them, then copy them into the bundle of the later campaign. |

The controller accepts unknown top-level keys and stores them with the declaration. They change the request identity (section 7).

**Credential rules.** The controller rejects with 400:

- a key that ends in `access_token`, `refresh_token`, `api_key`, `client_secret`, `password`, `private_key` or `token` (for example `pad_token`);
- a string that contains `.secrets`, `client_secret.json`, `token.json` or `service-account.json` (for example `cache/my_token.json`), or an argument such as `--token` or `--api-key`;
- an output or checkpoint whose name matches a credential pattern (for example `credentials*.json`, `token_*.json`, `*.key`, `*.pem`, `.env`).

A name such as `tokenizer.json` is not a credential name. Do not put credentials in declarations, bundles, arguments, environment values, outputs or logs.

**Other storage modes.** When `managed_storage` is empty, nothing binds an asset or starts a container. The controller then rejects `assets`, `asset_sha256` and every `tasks[].container` with 400 at plan and at acceptance.

## 2. Asset identifiers

- An asset is a regular file pinned by name, kind, size and SHA-256. The operator sets either a local `path` or `"source":"unity"` under `managed_storage.assets`. Supported kinds are `image`, `runtime`, `model` and `dataset`.
- A local catalog path must be absolute, without `..`, and outside credential folders.
- The project knows only the name and the expected digest. It never sends or reads the catalog path.
- A directory is not an asset. Pack it as one file. For an operator entry with `"format":"squashfs"`, the job mounts the file as a read-only directory and extracts nothing. For any other archive, extract it at run time into the per-attempt temporary directory and include the extracted size in `storage_bytes`.

## 3. Digest checks before submission

### 3.1 Expected digest (project pin)

1. At plan and at acceptance, the controller resolves each name in the current catalog. An unknown name gives 400 `unknown managed asset NAME`.
2. If `asset_sha256[NAME]` differs from the catalog digest, plan and acceptance give **409 Conflict**. No placement, no bundle publication, no reservation.
3. A key in `asset_sha256` that is not in `assets`, a name in `assets` with no key, or a value that is not 64 lowercase hex digits, gives 400.
4. The plan reply and every campaign reply contain a path-free `assets[]` (section 8.1). A caller that relies on the pins checks that each `sha256` equals its pin. A plan reply without `assets[]` comes from a controller older than plugin version 0.25.0, which does not check pins. The caller then stops before acceptance.

### 3.2 Source and cache verification

[Persistent Unity inputs](managed-campaign-storage.md#keep-inputs-on-unity) need no controller-host file. Planning checks the catalog offline. Acceptance checks the Unity verification stamp and can restore a missing object from its pinned Drive backup. An unavailable or changed source returns 503 before the controller reserves scratch. The Worker rechecks the stamp at staging. Each allocation verifies the file against its size and SHA-256 before running the task.

Local inputs must be single-link regular files with the pinned size and no symbolic link in the path at plan and acceptance. A missing or wrong-size source returns 503. On a scratch miss the controller hashes the local file, uploads it to a private temporary file, verifies the upload and renames it under the digest lock.

For a scratch hit, staging can reuse a [previous SHA-256 check](adr/0018-scratch-asset-verification.md) when the current read-only file matches both the controller's record and the Unity stamp. Missing or stale evidence triggers full verification of that file. The `source_staged` event reports the number of distinct scratch digests that skipped the full read in `scratch_assets_reused`. Its `cache_hit` field describes the experiment bundle separately.

A staging failure stops submission and appears as a campaign error beginning with `stage:`. The controller tries again after a [wait that doubles](backend-campaigns.md#failure-and-recovery) up to ten minutes; `stage_backoff` in the campaign reply shows it. A failure inside an allocation ends that attempt before the project command runs.

### 3.3 Incremental charge for assets (scratch)

- At acceptance the controller checks scratch for `storage_bytes` plus each new digest it must upload to scratch. Direct Unity bindings add no scratch bytes. Budget for any files the project extracts.
- A digest is not charged again when a verified copy is already in the scratch cache, or when another unfinished campaign on the same scratch root already counts it.
- Each digest counts once for each scratch root across all unfinished campaigns. The charge ends when the campaign ends. The cache file stays.
- If a credited cache file disappears before staging, staging checks scratch capacity again and reserves the size before it uploads the file again.

### 3.4 Protection of shared references

- The cache directory and its lock directory are owner-only (mode 0700). A cache file must be a regular file of the operator with one link, no group or other access, and no write permission (mode 0400).
- Cache operations do not follow symbolic links.
- Containers mount each asset read-only.
- Result reclamation removes only the selected result files of one reviewed attempt. Shared assets, logs, other scratch files and historical trees stay ([reclamation and rollback](managed-campaign-storage.md#reclamation-and-rollback)).

## 4. Runtime bindings

### 4.1 Values that every task gets

| Name | Value |
| --- | --- |
| `HPC_OUTPUT_DIR` | The output directory of the task. All attempts of the task use the same directory. |
| `HPC_TASK_ID`, `HPC_ATTEMPT`, `HPC_CAMPAIGN_ID` | Identity of the attempt. |
| `HPC_HARDWARE_PROFILE_ID` | `model_class`, or `cpu` for a CPU task. |
| `HPC_ASSET_<NAME>` | Absolute path of the verified, read-only cache file of each declared asset. For a squashfs asset, the mounted directory `/hpc-assets/<NAME>`. |
| `HPC_POOL_DIR` | With `work_pool`, one writable directory that all tasks and attempts of the campaign share. |
| `HOME`, `TMPDIR`, `APPTAINER_TMPDIR`, `XDG_CONFIG_HOME`, `XDG_DATA_HOME`, `XDG_STATE_HOME`, `XDG_RUNTIME_DIR` | Directories in the per-attempt runtime directory on scratch. |
| `XDG_CACHE_HOME`, `UV_CACHE_DIR`, `APPTAINER_CACHEDIR`, `VLLM_CACHE_ROOT`, `TRITON_CACHE_DIR`, `HF_HOME`, `HF_HUB_CACHE`, `HF_DATASETS_CACHE`, `TORCH_HOME` | `cache/<tool>` in the per-attempt runtime directory. |
| `{output_dir}` in `argv` | The same string as `HPC_OUTPUT_DIR`. |

The working directory is the staged source snapshot. Treat it as read-only. Write only under `HPC_OUTPUT_DIR` and the runtime directories. Never build these paths yourself. Read them from the environment.

### 4.2 Shell mode (no `container`)

- The job script starts with `--export=NIL`. It exports the values of section 4.1. Then it runs `env -- <task.env> <argv>`, quoted as literal words.
- `task.env` cannot replace a controller value, because the controller rejects those names before submission.
- The command uses the interpreter that it finds on the node `PATH` (section 4.5).

### 4.3 Managed container mode (`container: "NAME"`)

```text
apptainer exec --containall --cleanenv --no-eval --no-mount home,cwd,hostfs,bind-paths
  --pwd <source> [--nv]
  --bind <source>:<source>:ro --bind <output>:<output>:rw --bind <runtime>:<runtime>:rw
  --bind <each asset file>:<same path>:ro
  <image asset file> env -- <task.env> <controller values of 4.1> <argv>
```

- All paths are the same inside and outside the container. `{output_dir}` and `HPC_OUTPUT_DIR` give the same directory.
- The controller values come after `task.env`, so the controller values win.
- The project can set other variables in `task.env`, for example `PYTHONPATH`, `PYTHONHASHSEED` or `TOKENIZERS_PARALLELISM`. Their values must use paths inside the container: the source path, the image's own paths, or `HPC_*` values.
- The image's own environment (for example `%environment` in an Apptainer definition) still applies inside the container. If it names paths that are not mounted, the task must not use them, or it must set its own values at run time from `HPC_OUTPUT_DIR`, `TMPDIR` or the source path. The values in `task.env` are literal. The controller does not expand variables in them, and Apptainer runs with `--no-eval`.
- The task must not start a second container or call SSH, file transfer or Slurm commands. A nested container is outside this contract.

**Controller-owned names** (400 in `task.env`): all names in section 4.1, `HF_TOKEN_PATH`, `HUGGINGFACE_HUB_CACHE`, `TRANSFORMERS_CACHE`, `PYTHONPYCACHEPREFIX`, `BASH_ENV`, `ENV`, `LD_PRELOAD`, `LD_LIBRARY_PATH`, `SINGULARITY_TMPDIR`, `GOOGLE_APPLICATION_CREDENTIALS`, `AWS_SHARED_CREDENTIALS_FILE`, and the prefixes `APPTAINER`, `SINGULARITY`, `SBATCH_`, `SLURM_`. `HPC_*` is rejected in all modes.

### 4.4 Disposable caches

Caches and temporary files go to `runtime/<task_id>/<attempt>/` under the campaign directory on scratch. They are not archived. They count toward `storage_bytes` while the campaign is unfinished. The controller does not delete them. A cache variable that is not in section 4.1 (for example `TORCHINDUCTOR_CACHE_DIR` or `PIP_CACHE_DIR`) follows its tool default, usually under `HOME` or `TMPDIR`, so it also stays on scratch. Do not point a cache outside these directories.

### 4.5 Site checks before the first managed submission

These points cannot be verified offline. The operator checks each of them on the site before the first managed submission:

1. `PATH` on the node in a job that starts with `--export=NIL`. The controller hardware preflight runs `python3` on the node before every command, also in container mode. Shell mode needs the task interpreter, and container mode needs `apptainer`.
2. `PATH` inside the container after `--cleanenv` and `env --`. The controller does not pass `PATH`. The command needs the image default `PATH`, or an interpreter path inside the image.
3. Site support for `apptainer exec --no-mount home,cwd,hostfs,bind-paths` and the effective site bind configuration.
4. A bind of the staged source path, which is a symbolic link to the source cache, and `--pwd` on that path. Also check that a path that the task resolves below `<source>` (for example `Path(__file__).resolve()` in Python) is readable inside the container.

## 5. Output paths

- `outputs` and `checkpoints` are relative paths under `HPC_OUTPUT_DIR`. No absolute path, no `..`, no `.controller/` prefix, no credential name. No selected path can be a parent of another selected path.
- A required output must be a regular, nonempty file with one link at the end of the attempt. A missing output fails the task (`missing` in the receipt). It is not retried as an infrastructure failure.
- Checkpoints are optional. Publish them by atomic rename.
- Retries use the same output directory. Write each final output atomically.
- `.controller/` under `HPC_OUTPUT_DIR` belongs to the controller (hardware evidence).

## 6. Errors that a caller branches on

| Result | Meaning | Caller action |
| --- | --- | --- |
| 202, `idempotent: false` | New campaign accepted. | Store the evidence of section 8.2. |
| 200, `idempotent: true` | Identical resend. The existing record is returned unchanged: the same campaign, the same frozen assets, the same attempts. No new placement, no new resolution, no new submission. | Treat as success. |
| 400 | Invalid declaration, including an unknown asset name, a missing or extra pin, asset fields in another storage mode, and a controller-owned variable. | Correct the declaration. Do not resend the same file. |
| 404 | Unknown campaign on a status, cancel, results or artifact route. | Report "unknown campaign". Do not submit again by itself. |
| 409 Conflict | The same `campaign_id` with a different declaration or source; a hardware class conflict; a pinned digest that differs from the catalog. | Stop. Do not retry. Use a new ID for new work, or resolve the pin with the operator. |
| 503 | Not available now: scratch lease, unknown or insufficient quota, no result pool fits, no ordered storage location fits, missing or wrong-size asset source. Nothing is accepted or reserved. | Stop and report the reason. The operator decides when to try again with the same file. |
| 500 | Controller fault. | Stop and report. A later identical resend is safe. |
| Connection failure | Controller not available (refused, timeout, name resolution). | Stop. No fallback to direct cluster access. |

Error body: `{"ok": false, "error": "<text>", "status": <HTTP status>}`. MCP clients see only the body text and `isError`, so they branch on `status`. Show `error` to people. It can contain operator paths, so do not store it in committed project files.

After acceptance, Worker failures (staging, lease, placement, reconciliation) do not change the HTTP result. The campaign shows `error: "<step>: <text>"`. Read `state` and `error` from status. The Worker tries again on its own.

## 7. Request identity, resend, retry, cancellation, recovery

- **Request identity** is `request_hash` in the campaign record: the SHA-256 of the canonical JSON of the validated declaration and the bundle SHA-256. The validated declaration contains the absolute, resolved `bundle.path`. An identical resend therefore needs the same declaration, the same bundle content **and the same bundle path**.
- `asset_sha256` is part of the declaration, so it is part of the identity. Resolved assets are not. An identical resend after a catalog change returns the old record with the old digest.
- **Retry**: the controller retries automatically only after `NODE_FAIL`, `PREEMPTED` or `BOOT_FAIL`, up to `max_attempts`. Each retry is a new attempt number with a new job name and one attempt record. An application failure needs a new campaign ID. A transfer retry never repeats compute.
- **Uncertain submission**: the controller records the intent before submission. After a restart it reconciles the intent with Slurm and never submits twice.
- **Cancellation**: `POST /api/v1/campaigns/<id>/cancel`, or the MCP tool `unity_campaign_cancel`. It cancels waiting tasks and ends live jobs through the controller.
- **Recovery**: there is no recover route. Read status, or send the identical declaration again. Do not create a new campaign while an attempt is uncertain. Operator recovery of a protected result copy is a controller-host command. It is not part of this contract.

## 8. Receipts and evidence

### 8.1 What the controller returns

| Location in `GET /api/v1/campaigns/<id>` | Fields |
| --- | --- |
| `id`, `state`, `request_hash`, `created_at`, `error` | Campaign identity and state. |
| `assets[]` | `name`, `kind`, `size_bytes`, `sha256` of each resolved asset, in declaration order. No path. Frozen at acceptance. |
| `spec.bundle_manifest.sha256`, `size_bytes` | Bundle identity. |
| `spec.backend.assets[]` | The frozen operator `path` or `unity_root` and optional `cache_hit`. Keep these private. |
| `tasks[].attempt`, `tasks[].state`, `tasks[].job_name` | Current attempt of each task. |
| `attempts[]` | `task_id`, `attempt`, `job_name`, `job_id`, `state`, `created_at`, `receipt`, `observation`. One row for each submission. |
| `tasks[].artifacts` | `files[]` and `controller_files[]`, each with `path`, `size_bytes`, `sha256`, `download_url` and optional `local_path`. Also `missing[]`, `complete`, `attempt`, `job_id`, `hardware`. |
| `stage_backoff` | `null`, or the wait after a failed upload: `failures` in a row, `next_try_at` (UTC), and `reason`: `scratch capacity`, `upload timed out`, `asset verification failed`, `lease unavailable`, or `upload failed`. |
| `result_archives[]` | `task_id`, `attempt`, `state`, `staged_bytes`, `error`, `file_count`, `routes`. With `?include_files=true`: the full `manifest` with hashes and Drive IDs. |

The plan reply has the same path-free `assets[]`. So do the replies of submit (also an identical resend), detail, cancel and the MCP status tool.

### 8.2 What the project stores

Store only these fields, in local ledgers and in committed files:

- `campaign_id`, `request_hash`, `spec.bundle_manifest.sha256`;
- for each request: the action, its UTC time, the HTTP status, or `unreachable` for a connection failure, the `idempotent` flag of a submit reply, and the campaign and task `state` values;
- each task's attempts: `attempts[].task_id`, `attempt`, `job_name`, `state`, and `job_id` when present;
- each resolved asset: `name`, `kind`, `size_bytes`, `sha256` from `assets[]`;
- each output receipt: `path`, `size_bytes`, `sha256`.

Do not store `spec.backend`, `local_path`, error texts or Drive IDs. They contain operator settings.

### 8.3 Read one result across runs

Use `GET /api/v1/results?project_id=retrieval-study`, `scripts/hpc-campaign project-results retrieval-study` or `unity_project_results` to list managed attempts. Follow `next_cursor` with `after` until null. The default page contains up to 50 attempts and `limit` accepts 1–100. Restart from the first page to see changes to an earlier attempt.

Each row in `results` includes `project_id`, `campaign_id`, `task_id`, `attempt`, `destination`, archive `state`, `recorded_at` (Unix seconds) and `files`. The journal records publication at that time. Listing makes no Drive calls and gives no guarantee of current availability. Pending attempts have no published files. Check for `local_verified` on local storage, `verified` on Drive or `reclaimed` on either. Task completion and publication can arrive in either order.

For example, send the following request once for a default Drive run and again with a later local campaign ID. The same reader works after settings change. URL-encode each query value.

```http
GET /api/v1/campaigns/run-1/artifacts?project_id=retrieval-study&task_id=evaluate&attempt=1&path=metrics.json
```

The controller verifies the selected bytes before streaming them. A declared checkpoint can also be read by its relative path. No sibling payload is required. A missing result or different project returns 404. A verification conflict returns 409. Check archive status on 503 and retry delivery after an outage without resubmitting compute. A blocked publication needs operator attention.

### 8.4 How the project verifies receipts

1. Download each output with `GET /api/v1/campaigns/<id>/artifacts?task_id=<task>&path=<path>`. It also supports managed checkpoint reads and retrieved diagnostics. The receipt's `download_url` is this route, relative to the controller origin. A client refuses a `download_url` that leaves the controller origin.
2. Compare the size and SHA-256 of the bytes with the receipt. A difference is a failed retrieval. Do not use the file.
3. A task is complete only when `state` is `completed`, `artifacts.complete` is true and `missing` is empty.
4. For a two-campaign pipeline, copy (never link) the verified outputs into the bundle of the next campaign and record their receipts as inputs.

## 9. Changes in plugin version 0.25.0

| Change | Compatibility |
| --- | --- |
| `asset_sha256` is required for each named asset in managed mode: 400 for a missing, extra or malformed key; 409 for a digest that differs from the catalog, at plan and at acceptance. Plan and campaign replies get the path-free `assets[]`. | Breaking for a managed declaration that names assets with no pin. `assets[]` is additive. |
| `assets`, `asset_sha256` and `tasks[].container` give 400 when managed storage is off. | Breaking for declarations that relied on the silent ignore. Those jobs ran without their image. |
| Plan and acceptance check that each asset source exists with its pinned size: 503 otherwise. | Earlier failure. The plan reads controller-host file metadata, not file content. |
| Scratch lease, quota, result pool, ordered location and asset source refusals give 503 instead of 400. Every error body has `status`. | Breaking for a caller that matches 400 for these refusals. The `status` field is additive. |

## 10. Verification

`tests/test_runner_contract.py` runs the contract offline with the synthetic fixture in `tests/fixtures/runner-contract-v1/` (see its `README.md`). Keep the fixture file modes (files 0644, directories 0755), because the bundle digest includes them. Each test uses the in-process HTTP handler, or a loopback server on port 0 with its explicit URL. No test uses the default controller URL. The login node is the local shell transport. Shims for `sbatch`, `squeue`, `sacct` and `scancel` reply as each test tells them. Shims for `ssh`, `scp`, `sftp` and `rclone` record each call and fail. The fixture asset is not a runnable container, so a recording `apptainer` shim runs the command on the host.

| Scenario | Expected result |
| --- | --- |
| Fixture copy | Each file matches `MANIFEST.sha256`. |
| Plan and submit both fixture declarations, then resend each | 200 plan with `assets[]` equal to the pins; 202 accept; 200 `idempotent: true`; different bundle digests; one attempt and one `sbatch` for each campaign. |
| Catalog entry replaced under the same name | New ID with the old pin: 409, no record. Resend of the accepted ID: 200 with the old digest. New ID with the new pin: 202. |
| Unknown asset, extra pin, missing pin, bad hex | 400, no remote command. |
| Controller-owned variable, unsafe output path | 400; paired: `PYTHONPATH` and `prepared/chunks.jsonl` are accepted. |
| Asset source missing, wrong size or a symbolic link | 503 at plan and acceptance, nothing reserved; paired: the correct file gives 202. |
| Scratch quota, result pool, lease, ordered location | 503, nothing reserved; paired: enough capacity gives 202. |
| Asset fields when managed storage is off | 400; paired: the declaration without them gives 202. |
| Shell-mode and container-mode jobs | Section 4 bindings, literal `task.env`, the bind list and `--pwd`, controller values after `task.env`. |
| Receipts | Downloads match receipts and the fixture `expected/` files; paired: a missing output fails with `missing`; a changed local result is a conflict. |
| `NODE_FAIL`, uncertain submission, cancellation | Attempt 2 in the same output directory; no second `sbatch` after a lost reply; `scancel` through the controller and state `cancelled`. |
| Controller not available | The client against a closed loopback port reports the connection error; no cluster command runs. |

Command, from the plugin root, with no bytecode and no pytest cache:

```sh
UNITY_CONTROLLER=http://127.0.0.1:9 python3 -B -m pytest -q -p no:cacheprovider --basetemp "$(mktemp -d)/pytest" \
  tests/test_runner_contract.py tests/test_managed_assets.py tests/test_managed_storage.py tests/test_campaigns.py \
  tests/test_campaign_contract.py tests/test_storage_placement.py tests/test_result_archive.py \
  tests/test_mcp_endpoint.py tests/test_shipping_safety.py
```

Before a change to the Worker pass, admission, submission intent, reconciliation or cancellation, also run the checks of `.claude/skills/verify-campaign-worker/SKILL.md`, with `TLA2TOOLS_JAR` set to a local, checksum-verified jar.
