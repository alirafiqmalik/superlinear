# Managed campaign storage

Use this mode for campaigns that compute in an allocated scratch directory, stage selected results under an owned result root and publish them to controller storage or Google Drive. Leave `managed_storage` empty to keep the existing fixed-root or ordered job placement behavior. Changing settings never relocates an accepted attempt.

## Before enabling the policy

1. Verify ownership, directory-specific quota readings, permitted result staging, compute-node mounts, effective container mounts and connectivity with the site. Mark a location eligible only after those checks. Keep scratch, personal and group quota pool names distinct and stable. Confirm that scratch reports the user quota across allocations. A mount-wide reading cannot establish it.
2. Record the actual scratch allocation path and expiry, with enough margin for queue delays, retries and transfers. Renew the allocation through the site and update the expiry for the same path and pool. Manual operation is the default. Enable automatic allocation and idle release as described below. It rejects missing, unowned or expired scratch, or an unverified scratch quota. On numbered scratch mounts such as `/scratch4`, the filesystem may report more than 15,000,000,000,000 bytes. The controller then reads the current user's `squota` row for that mount, rounds usage up and limits down, and also checks physical free space. An unknown reading blocks admission.
3. For Drive publication, set up the local Drive route first. Enable direct transfer only when the isolated Unity Python, credentials, network and destination have passed a synthetic test. Both routes need access to the same Drive folder and file IDs. Keep the controller journal, bundle objects, local results and their backups outside the cluster.
4. Pause new admissions for cutover. Resolve unfinished campaigns and outstanding transfers. Confirm every active runner submits both estimates. Preserve the previous settings and historical roots for rollback.

[Unity storage guidance](https://docs.unity.rc.umass.edu/documentation/cluster_specs/storage/) describes rolling snapshots of home and work. Scratch has no such protection. Verify permission to stage retained results in home separately from compute I/O.

## Operator settings

This is a synthetic fragment for `PATCH /api/v1/backend`. Replace the example locations, expiry, limits and folder ID in private settings. All three locations start disabled. In manual mode the chosen scratch directory must already exist. Set each quota anchor to an existing owned directory that reports its pool's quota. Never scan the group allocation or a whole home directory.

```json
{
  "storage_locations": [],
  "managed_storage": {
    "scratch": {
      "path": "/scratch/operator/allocation/controller",
      "quota_anchor": "/scratch/operator/allocation",
      "quota_pool": "scratch", "eligible": false, "headroom_bytes": 100000000000,
      "expires_at": 1893456000, "margin_seconds": 86400
    },
    "home": {
      "path": "/home/operator/unity-controller-workspace",
      "quota_anchor": "/home/operator",
      "quota_pool": "personal", "eligible": false, "headroom_bytes": 0, "buffer_percent": 10
    },
    "pi": {
      "path": "/work/group/operator/unity-controller-workspace",
      "quota_anchor": "/work/group/operator",
      "quota_pool": "pi", "eligible": false, "headroom_bytes": 150000000000
    },
    "assets": {},
    "drive": {"folder_id": "REPLACE_WITH_DRIVE_FOLDER_ID", "direct": false, "retention_seconds": 604800}
  },
  "storage_index": {
    "auto_reclaim": false,
    "pools": {
      "personal": {
        "kind": "personal", "roots": ["/home/operator/unity-controller-workspace"],
        "quota_path": "/home/operator", "headroom_bytes": 10000000000
      },
      "pi": {
        "kind": "shared", "roots": ["/work/group/operator", "/work/group/owned-two", "/work/group/owned-three"],
        "quota_path": "/work/group", "remote_root": "/work/group/operator/old-controller",
        "headroom_bytes": 150000000000
      },
      "scratch": {
        "kind": "personal", "roots": ["/scratch/operator/allocation/controller"],
        "quota_path": "/scratch/operator/allocation", "remote_root": "/scratch/operator/allocation/controller",
        "headroom_bytes": 100000000000
      }
    }
  }
}
```

The Storage index uses the pool's `quota_path` only for the quota reading. Its `roots` list is the scan allowlist. Keep all old owned roots in the shared pool until retirement. A pool's optional `remote_root` identifies its source cache. The first configured controller root holds the shared scan output. Use an owned, persistent directory for it. Keep `auto_reclaim` off.

## Runner contract, schema 1

This CPU declaration works with an existing, nonempty portable bundle at the specified path. The runner owns scientific commands, dependencies and output selection. It must use the controller for submission, staging and recovery. A controller outage stops those operations.

```json
{
  "schema_version": 1, "campaign_id": "prepare-v1",
  "bundle": {"path": "./example-source"},
  "storage_bytes": 1000000000, "result_bytes": 10000000,
  "tasks": [{
    "task_id": "prepare",
    "argv": ["python3", "prepare.py", "{output_dir}"],
    "outputs": ["prepared/result.json"],
    "checkpoints": ["restart.bin"],
    "resources": {"gpu_count": 0, "walltime_seconds": 600}
  }]
}
```

* `storage_bytes` covers peak scratch writes across concurrent tasks and retries. Include temporary uploads, extraction, logs, caches, working outputs and one temporary copy of the largest checkpoint. The controller separately charges each new local asset digest once per scratch root. If a credited cache file disappears, staging rechecks scratch capacity before restoring the pin. Changed files block staging.
* `result_bytes` covers the sum of all retained attempt copies, including checkpoints, retries and allocation overhead. Each attempt archives declared outputs and existing selected checkpoints. If a retry exceeds the remaining estimate, it can reserve the measured difference after another locked capacity check. Use regular, single-link, relative file paths. Missing required outputs prevent successful completion. Checkpoints are optional and should be published by atomic rename. A periodic pass also keeps a verified local copy while a task runs. A file created and lost between polls cannot be recovered.
* To use a pinned image, runtime, model or dataset, put an entry such as `"IMAGE":{"kind":"image","path":"/srv/inputs/cpu.sif","size_bytes":12345,"sha256":"<64 lowercase hex digits>"}` under the operator's `managed_storage.assets`. Use `path` for an initial local source or [keep inputs on Unity](#keep-inputs-on-unity). Use an archive for a directory and budget for extraction on scratch. Declare `"assets":["IMAGE"]` and `"asset_sha256":{"IMAGE":"<the same 64 lowercase hex digits>"}` at campaign level and optionally `"container":"IMAGE"` on the task. A pin that differs from the catalog gives 409. A missing or wrong-size source gives 503. The command reads `HPC_ASSET_IMAGE` and `HPC_OUTPUT_DIR` from its environment. Choose uppercase asset names. Do not put credentials in inputs or bindings.
* The controller sets scratch HOME, temporary paths and cache variables for uv, Apptainer, vLLM, Triton, Hugging Face, Torch and XDG. It rejects overrides of controller-owned names. Managed Apptainer commands use a clean environment and explicit read-only source and asset mounts, plus writable output and per-attempt runtime mounts. Verify `--no-mount` support and site-specific binds before use. Launching arbitrary other containers inside a command is outside this guarantee.

The [runner contract](runner-contract.md) gives the full rules for assets, bindings, errors and receipts.

The Planner checks the declaration without probing or reserving Unity storage. Acceptance checks the quota under the campaign lock. The personal test is `100 * (used + unconsumed reservations + incoming) < (100 - buffer_percent) * limit`, plus any free-space floor. With 75 GB used and 5 GB outstanding on a 100 GB quota, 9 GB fits and 10 GB falls through to the PI pool. That pool has independent headroom. If neither fits, no campaign is accepted and the reply is 503. The frozen choice and fallback reason are in `spec.backend.managed_storage`. An identical resend reuses them. A fresh campaign ID selects again.

## Keep inputs on Unity

Models, runtimes, images and datasets stay on Unity between campaigns. The controller puts each one under the home root first, and under the PI root only when home has no room. [ADR 0019](adr/0019-home-first-assets-and-idle-retirement.md) gives the reasons.

```mermaid
stateDiagram-v2
    [*] --> Local: catalog entry with a path
    [*] --> Persistent: --from-unity
    Local --> Scratch: first campaign uploads it
    Scratch --> Persistent: copied inside Unity after use
    Local --> Persistent: asset_store --activate
    Persistent --> Persistent: a campaign uses it, the timer restarts
    Persistent --> Drive: no use for asset_idle_seconds, verified copy first
    Drive --> Persistent: next campaign that pins it
```

`asset_idle_seconds` is the time without use before an asset moves to private Drive. Zero turns off both promotion and retirement. Set 15 days with

```bash
scripts/hpc-storage policy --asset-idle-days 15
```

Retirement needs the private rclone layout. If the Drive copy cannot be verified, the asset stays on Unity and `events.jsonl` gets an `asset-retired` line with the reason. An asset that an unfinished campaign names never retires.

To pin a file that is already on Unity, name it and its kind. The bytes stay inside the cluster.

```bash
python3 -m controller.asset_store WEIGHTS --kind model --squashfs --from-unity /home/operator/build/weights.sqsh
```

Use `--squashfs` for a directory that you packed with `mksquashfs`. The job mounts that one file as a read-only directory, and `HPC_ASSET_WEIGHTS` names the directory. No job extracts it, so it needs no `storage_bytes`.

### Move existing entries

Use controller version 0.31.0 or later. Set `UNITY_HPC_DATA` to the running service's data directory. Check that the eligible home and PI paths are dedicated, operator-owned directories on persistent storage and that compute nodes can read them. Check both quotas in the Storage index.

1. Keep the original catalog entries and source files until you have checked the new bindings. Publish just the selected pins from the controller checkout.

   ```bash
   python3 -m controller.asset_store IMAGE RUNTIME WEIGHTS
   ```

2. Check the returned digests. To verify private Drive backups and switch all three names in one settings update, run the command below. Omit `--backup example-project` for Unity alone. The backup option requires the private rclone layout and the local sources on first publication.

   ```bash
   python3 -m controller.asset_store IMAGE RUNTIME WEIGHTS --backup example-project --activate
   ```

3. Submit a new campaign with the same pins and check its declared results. A resend of an accepted campaign preserves its original bindings. Keep local sources that any unfinished campaign, other catalog entry or separate project still needs.
4. To roll back, restore the original entries and matching files before reverting the service. Keep the new controller until all campaigns with Unity bindings finish.

The command checks quota and active reservations before writing. It reserves the bytes in the chosen quota pool while it copies. A verified copy in home, PI or scratch is copied inside Unity. Only a file that Unity does not have is uploaded. Files go to `<root>/asset-cache/<sha256>` through a private temporary file. A retry reuses verified files and removes interrupted partials for that digest under its lock. The command creates no local migration tree and never deletes controller-host files. After activation it removes the same digest from the other persistent root when no unfinished campaign uses it there.

Activation replaces `path` with `"source":"unity"` and records `location` as `home` or `pi`. With a backup, the entry also records `backup.project_id` and `backup.file_id`. Backups use the project's `assets/<sha256>` in private Drive. A missing Unity file can be restored during a new acceptance. Recovery streams the pinned Drive file through the controller without retaining a local copy. A conflict or failed verification leaves existing data untouched. Correct the cause and resend the same declaration. If the original file has changed, investigate before moving it aside. The controller never overwrites a conflicting object.

## Edit storage limits and cleanup delays

Run `scripts/hpc-storage policy` to read the live numeric settings. Change just the values you need. For example, to leave 30 decimal GB free at home and release scratch on the first safe controller pass, run

```sh
scripts/hpc-storage policy --home-buffer-gb 30 --cache-grace-hours 0 --idle-seconds 0 --retention-seconds 0
```

The fixed buffer replaces the percentage. With 100 GB available and 5 GB already reserved, up to 65 GB of new results fit. A larger request falls through to the PI check. To switch back to percentage mode, run `scripts/hpc-storage policy --home-buffer-percent 10`. Percentage mode requires usage strictly below the threshold.

For other limits, save the current values, edit the JSON and apply the file.

```sh
scripts/hpc-storage policy > storage-policy.json
scripts/hpc-storage policy --file storage-policy.json
```

The file can contain a subset of the fields. Values are integers in the units named by each key. If both `home_headroom_bytes` and `home_buffer_percent` are positive, both checks apply. Set the unused one to zero. Changes to headroom also update the matching index pool. The controller validates the whole patch before saving it. This interface leaves paths, credentials, lease identity and project configuration outside the editable file. The file is an input to the command. Editing it alone leaves the service unchanged.

`scratch_idle_seconds` controls how long the controller waits once obligations clear. `reclaim_grace_hours` controls source snapshot age. `result_retention_seconds` is fixed when a campaign is accepted. With all three at zero, automatic scratch release runs on the first safe Worker pass. `asset_idle_seconds` controls the [life of inputs on Unity](#keep-inputs-on-unity). Results and inputs have separate delays, so results can leave at once while inputs stay. `poll_seconds` controls the interval between passes. The advance margin for starting a job, `scratch_margin_seconds`, protects running work and adds no cleanup delay. Change scratch headroom and margin while the lease is idle. Explicit result reclamation still requires separate approval. To remove delivered results without a separate approval, set the backend flag `automatic_reclaim` to `true`. The controller then applies the same checks to each terminal campaign after its frozen retention time. A failed check keeps the Unity copy and records the reason in `result_archives`.

## Automatic scratch allocation and release

Set the top-level backend flag `automatic_scratch` to `true` with a managed policy and a persistent Storage index pool with a controller root. Keep the scratch pool dedicated to one allocation. The controller writes the lease record, placement and index settings together in the private backend file. Keep a protected copy of that file for rollback. Do not copy lease records between hosts.

* To start without a lease, set `scratch.eligible` to `false`, omit its pool from `storage_index.pools` and use a template anchor such as `/scratch4/workspace/operator-template`, its `controller` child, a positive placeholder expiry of 1 and a margin of at least 86400 seconds. The mount must match the site's workspace filesystem. Preserve the existing quota pool name and headroom.
* Planning, invalid declarations and identical resends cannot allocate. The first new valid submission requests 30 days with `ws_allocate` under the campaign lock. The controller checks the site's exact listing, ownership, private directory and lease marker before probing assets and quotas. A quota refusal can leave an idle lease. Overlapping submissions reuse the allocation.
* An existing eligible allocation remains manual and protected. Keep its matching personal index pool enabled. After independent cleanup, the operator may authorize one handover with `python3 -m controller.scratch_lease --approve-manual ANCHOR --inode INODE --expiry EPOCH --reclaimed CAMPAIGN ...` on the service host with its data directory. Include all campaigns present at cutover. The command checks their reclamation and the live owner, identity and expiry. The ordinary idle checks still apply. An expired manual lease can also be replaced on demand after its absence and settled obligations are confirmed.
* Inspect `scratch_lease` in `GET /api/v1/backend` or `unity_backend` status. A pending allocation or release is reconciled by name and identity. On missing proof, inspect the named allocation and the private record. Preserve unrecognized data. Never fabricate a marker or retry under a fresh name to resolve an ambiguous reply.
* The controller warns near expiry. Renew through the site on the same path before the margin. New automatic admissions read the current expiry. Queued scripts keep the last-start deadline set at submission. A renewal cannot rewrite a queued script. An attempt that cannot fit its rounded wall time and safety margin must wait for safe placement. An explicitly approved manual handover pins the expiry as well as the path.
* Automatic mode defaults to zero idle delay, zero source-cache grace and zero result retention unless values are explicitly configured. Release requires terminal attempts, verified or reclaimed results or an empty result record, and no active transfer, index scan or reclamation. Unknown files, mismatched outputs, missing receipts and recovery-only records hold the lease. Treat per-attempt runtime caches and the contents of verified source snapshots as disposable. Put valuable data in declared outputs and checkpoints.
* The controller uses `ws_release` without the permanent deletion flag. It preserves retained results in home or PI, the local journal, recovery copies and Drive. After a confirmed release, explicit result reclamation still checks the frozen result root and verifies local and Drive evidence. It skips the retired scratch path. The next new submission obtains a fresh allocation.

## Project result storage

The runner sets `project_id` and optionally `result_storage` on each campaign. Use the same project ID across runs. The controller resolves the preference during planning and again under the acceptance lock. The accepted value lives in `spec.backend.managed_storage.result_storage`. Resending an identical request returns that original choice. Use a new campaign ID to change it.

| Preference | Publication and reads |
| --- | --- |
| `auto` or omitted | Google Drive when the operator configured a Drive folder, otherwise controller-local. An outage leaves Drive work pending. |
| `gdrive` | Requires a configured Drive folder. The reader verifies a single requested object against the frozen receipt. |
| `local` | Keeps verified files on the controller host. No Drive credentials or connectivity needed. Use the runner to export files to a checkout. |

Omit `managed_storage.drive` for a local-only installation. To set retention without enabling Drive, supply only `retention_seconds` there. Scratch, home-first placement and PI fallback apply to either destination. Unmanaged campaigns retain their local artifact workflow and reject explicit Drive. Existing managed campaigns without a frozen preference keep their original local copies and Drive delivery.

## Transfers and recovery

Active jobs use `<scratch>/campaigns/<campaign>/` and share their task output path between retries. Home and PI use identical `<root>/results/<campaign>/<task>/a<attempt>/<relative file>` paths. The controller publishes one verified directory in the selected root. Budget controller space for in-flight attempt copies, checkpoint recovery and temporary downloads. Local publication keeps the verified attempt directory. New Drive publications retire ordinary transfer files after committing verified Drive receipts. A crash can leave extra transfer files. Recovery copies require separate review. Diagnostics stay local. A retry waits for collection of the previous attempt. Drive uploads run independently, including after the campaign finishes.

Read `result_archives` in campaign detail for status, routes and file counts. Request `GET /api/v1/campaigns/<id>?include_files=true` for the selected manifest, hashes, bytes and Drive IDs. A completed task alone does not establish Drive recovery.

| State | Meaning and next action |
| --- | --- |
| `pending` | Preserve scratch. Check the error, available capacity and lease. |
| `staged` | The result directory is verified. Local retrieval retries independently of compute. |
| `protected` | Staging failed and a verified local recovery copy exists. Restore capacity and wait for retry. If staging cannot resume, review the copy and use the recovery command below. |
| `empty` | No selected files were available. Check scheduler outcome and missing outputs. |
| `local_verified` | Controller-local publication verified. Include the attempt directory in controller backups. |
| `local` | Local verification succeeded. Drive work is pending or retrying. |
| `blocked` | Drive reported a conflict, invalid input or failed verification. Keep all copies. |
| `verified` | All selected Drive files verified. Retention and cleanup approval still apply. |
| `reclaimed` | The operator reclaimed the exact retained files. The published destination remains available. |

With explicit approval to use the protected local copy, run `python3 -m controller.result_archive CAMPAIGN TASK ATTEMPT --use-recovery` on the controller. This allows reconciliation and either publishes locally or queues route A for Drive. Cancellation uses the same destination. These exceptional copies always require manual cleanup review. Do not move an in-flight attempt. Monitor scratch expiry until all valuable data has a verified copy elsewhere.

### Private project archives

For a private My Drive archive, create one top-level `unity_experiments` folder. Pin its Google Drive ID, keep it private and configure a Google Drive remote in the controller service account's local rclone configuration. This mode uses the verified controller copy (route A). It requires Linux and rclone with Drive SHA-256, ownership, permissions and original ID support. Version 1.76.0 was tested. Set the following policy in private backend settings.

```json
{"folder_id":"REPLACE_WITH_DRIVE_FOLDER_ID","rclone_remote":"research","direct":false,"retention_seconds":604800}
```

Add a stable `project_id` such as `retrieval-study` to each new campaign. Reuse that identifier across campaigns in the same project. The controller layout separates project inputs from results and records the project in each attempt manifest.

```text
My Drive/unity_experiments/
  _catalog/controller-layout-v1.json
  projects/<project_id>/project.json
  campaigns/
  results/<campaign_id>/<task_id>/a<attempt>/
    files/<original relative output or checkpoint path>
    manifest.json
```

To select this layout, provision private `projects/`, `campaigns/` and `results/` folders under the pinned root. Publish `_catalog/controller-layout-v1.json` last, containing exactly `{"version":1}` followed by one LF byte. Keep the marker in place. A conflicting marker or missing required folder blocks publication. Roots without a marker continue using `<project_id>/campaigns/<campaign_id>/<task_id>/a<attempt>/`.

For a migration, stop archive writers and upgrade all clients first. Check campaign IDs for collisions across projects. Move each campaign folder by ID from `<project_id>/campaigns/` into `results/` and each project folder into `projects/`. Keep `_catalog/` and `_unmapped/` at the root. Preserve all object IDs, historical manifests, project metadata and import receipts. Publish the marker and verify the relocated archives and catalogue before resuming transfers. Verification uses the current folder hierarchy and compares the exact original manifest bytes, including their original path strings.

The manifest records the project, campaign, task, attempt, file IDs, sizes, SHA-256 hashes and relative paths. It is published last. The controller journal retains its ID and SHA-256. Inspect the campaign with `include_files=true` for receipts. To restore, download the manifest by its recorded ID, check the pinned folder and attempt, then restore each file by ID into a fresh directory, verifying its size and SHA-256. Preserve the journal independently.

The controller serializes writers, verifies existing objects and fills gaps on retry. It refuses conflicting content, extra files, duplicate names and shared folders. For a blocked attempt, inspect the receipt and resolve the conflict. Run `python3 -m controller.result_archive CAMPAIGN TASK ATTEMPT --retry-drive` to resume with the recorded identities. Keep older backups read-only and catalogue them by Drive ID, including same-name folders. A name match alone gives no evidence of equal content.

#### Project folders and historical imports

Run the following commands from the plugin directory with the controller's private settings and rclone configuration. The commands use the controller's Drive lock. Wait for any active transfer to finish.

```sh
python3 -m controller.drive_catalog projects
python3 -m controller.drive_catalog init retrieval-study
python3 -m controller.drive_catalog verify
python3 -m controller.drive_catalog files retrieval-study
python3 -m controller.drive_catalog duplicates
python3 -m controller.drive_catalog --inventory-sha256 "$INVENTORY_DIGEST" restore "$SOURCE_ID" ./recovered.bin
```

Of these commands, only `init` writes to Drive. It creates the project folder and a stable `project.json` for the chosen ID. The `folders` field lists supported roles. The controller creates each role folder when it first publishes data there. Repeating `init` verifies existing metadata and leaves unused folders absent. The live `projects` command lists project IDs and Drive folder IDs. Initializing a folder does not submit a campaign or modify campaign settings.

| Project role | Contents |
| --- | --- |
| `campaigns` | Verified attempts live under the root `results/` in the controller layout. The project role in existing metadata stays unchanged. |
| `datasets/` | Research inputs |
| `assets/` | Models, runtimes and reusable dependencies |
| `studies/` | Experiment material spanning runs |
| `legacy/` | Historical backups with incomplete run identity |

The private `_catalog/` directory holds the import snapshot. Keep `projects.json`, `inventory.csv` and the dated records in `migration-history/` together. Use `files _unmapped` for imports without an established project. The snapshot covers historical imports. Later campaign attempts have their own manifests and controller receipts. Preserve a copy of the inventory digest and migration record outside Drive.

Each inventory row records the original Drive ID and path, project, role, file size and SHA-256. It also gives the destination ID, path, object size, object SHA-256 and byte offset. In the controller layout, `files` reports the relocated `current_drive_path` alongside the original `drive_path`. Identical files can refer to a single verified object, even across projects. Some objects are uncompressed tar files with members named by SHA-256. Use the original file ID to select the correct range even when paths repeat. Restoring a historical compressed backup recovers the backup file itself.

`verify` checks the pinned root, permissions, file identities, object sizes and hashes. Compare its inventory digest with the independent receipt. Supply `--inventory-sha256` before an inventory command to require an exact match. `restore` checks the containing object, reads the selected byte range, verifies the individual digest and publishes to a new local path. It never extracts member paths. `duplicates` groups nonempty source files by digest. Keep every original until a separate, owner-specific review authorizes cleanup. No catalogue command removes a file or changes sharing.

### Google API transport

Without `rclone_remote`, the Google API routes use a single destination folder with generated file IDs and a journal on the controller. Route B uses Unity's credentials and uploads from the staged directory. Route A uses the verified controller copy and local credentials. A direct availability or authentication failure can fall back to A without copying a credential. A conflicting Drive object or failed digest check stops that transfer. Both routes journal [pre-generated Drive IDs](https://developers.google.com/workspace/drive/api/guides/create-file) before uploading binary files. Interrupted files may restart at byte zero under the same ID. Verification checks parent, identity, size and [SHA-256](https://developers.google.com/workspace/drive/api/reference/rest/v3/files), downloading to hash if necessary. The controller retries failures with increasing delays and retains data.

### Google API credentials

On each transfer host use only the account's private `~/.secrets/clouds/gdrive/`. Use mode 0700 on each directory from `.secrets` down and 0600 on each regular file. Use OAuth `client_secret.json` with `token.json`, or a suitable `service-account.json` alone. Symlinks, extra links, wrong owners and unsafe modes fail closed. No Unity Google credentials are needed for A. Use `google-api-python-client`, `google-auth`, `google-auth-httplib2` and `httplib2` in the transfer interpreter. The Unity helper runs isolated Python, so user site packages alone are insufficient. Token refresh stays in memory. Reauthorize privately if required.

Never put keys or tokens in campaign JSON, project files, command arguments, logs, archives, backups or shared storage. Checks for known names cannot identify arbitrary secrets hidden in file contents. Restrict jobs to trusted code. Owner-only permissions do not isolate same-user processes. Inspect actual mounts and job access without reading credential contents. Unity snapshots can include credentials in home. The controller never manages those snapshots.

### Reclamation and rollback

Review a single terminal attempt with `python3 -m controller.result_archive CAMPAIGN TASK ATTEMPT`. Only after approval, add `--apply` to reverify the chosen destination and remove matching selected files from its result directory and the final attempt's scratch output. For a new Drive attempt this restores the files into a private temporary directory for a fresh local check and rechecks Drive before removal. Budget space for the full attempt. For local publication the controller hashes its permanent copy. Other scratch files, logs, shared assets, historical trees and unknown files stay in place. The separate `hpc-storage --pool NAME reclaim` operation covers only source snapshots. Neither operation authorizes historical cleanup.

For rollback, pause admission, keep the journal and all roots, drain managed transfers and restore the previous settings for new work. Keep a controller that understands the frozen archive layout until every managed campaign and archive is resolved. Verify restore receipts, scientific evidence, model pins, dependencies and link reconstruction before presenting any historical path for removal.
