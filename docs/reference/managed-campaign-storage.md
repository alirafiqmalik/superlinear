# Managed campaign storage

Use managed campaign storage to run tasks in an allocated scratch directory, stage selected results under an owned home or PI root, and publish verified outputs to Google Drive or the controller host. Leave `managed_storage` empty for fixed-root or ordered placement. Settings changes never relocate an accepted attempt. For declaration fields, assets, bindings, errors, and receipts, see the [runner contract](runner-contract.md).

This page describes the default cluster. [Another cluster](../guides/clusters.md#shared-models-datasets-and-containers) has no lease, no home location, and no automatic cleanup.

## Operator settings

Before enabling managed storage:

1. Verify ownership, directory-specific quota readings, permitted staging, compute-node mounts, container mounts, and site connectivity. Mark a location `eligible` only after these checks pass. Keep scratch, personal, and group `quota_pool` names distinct and stable.
2. Record the scratch allocation path and expiry with margin for queue delays, retries, and transfers. On numbered scratch mounts that report more than 15,000,000,000,000 bytes, the controller reads the user's `squota` row, rounds usage up and limits down, and checks physical free space. An unknown reading blocks admission. Home and work have rolling snapshots. Scratch does not.
3. Configure Drive route A on the controller host before enabling direct route B. Enable direct transfers only after isolated Unity Python, credentials, network, and destination pass a synthetic test. Both routes must share the same Drive folder and file IDs. Keep the campaign journal, bundle objects, local results, and backups off the cluster.
4. Pause new admissions for cutover, drain unfinished campaigns and transfers, confirm active runners send `storage_bytes` and `result_bytes`, and keep previous settings and historical roots for rollback.

Apply settings with `PATCH /api/v1/backend`. Replace every placeholder path, expiry, limit, and folder ID in private settings. All three locations start disabled. In manual mode, the scratch directory must already exist. Set each `quota_anchor` to an existing owned directory that reports its pool quota. Never scan a group allocation or a whole home directory.

```json
{
  "storage_locations": [],
  "managed_storage": {
    "scratch": {"path": "/scratch/operator/allocation/controller", "quota_anchor": "/scratch/operator/allocation", "quota_pool": "scratch", "eligible": false, "headroom_bytes": 100000000000, "expires_at": 1893456000, "margin_seconds": 86400},
    "home": {"path": "/home/operator/unity-controller-root", "quota_anchor": "/home/operator", "quota_pool": "personal", "eligible": false, "headroom_bytes": 0, "buffer_percent": 10},
    "pi": {"path": "/work/group/operator/unity-controller-root", "quota_anchor": "/work/group/operator", "quota_pool": "pi", "eligible": false, "headroom_bytes": 150000000000},
    "assets": {},
    "drive": {"folder_id": "REPLACE_WITH_DRIVE_FOLDER_ID", "direct": false, "retention_seconds": 604800}
  },
  "storage_index": {
    "auto_reclaim": false,
    "pools": {
      "personal": {"kind": "personal", "roots": ["/home/operator/unity-controller-root"], "quota_path": "/home/operator", "headroom_bytes": 10000000000},
      "pi": {"kind": "shared", "roots": ["/work/group/operator", "/work/group/owned-two"], "quota_path": "/work/group", "remote_root": "/work/group/operator/old-controller", "headroom_bytes": 150000000000},
      "scratch": {"kind": "personal", "roots": ["/scratch/operator/allocation/controller"], "quota_path": "/scratch/operator/allocation", "remote_root": "/scratch/operator/allocation/controller", "headroom_bytes": 100000000000}
    }
  }
}
```

The Storage index uses `quota_path` only for quota readings and `roots` as its scan allowlist. Keep old owned roots in the shared pool until retirement. An optional `remote_root` identifies that pool's source cache. The first configured controller root holds shared scan output and should sit on persistent owned storage. Keep `auto_reclaim` set to `false`.

The Planner checks declarations without probing or reserving Unity storage. Acceptance checks quotas under `campaigns.lock`. For results and persistent assets, the controller tries the home root first, then the PI root, and returns HTTP 503 with nothing reserved if neither fits. Jobs and projects do not depend on which root holds a file, so a move to PI is normal operation. The home test requires `100 * (used + unconsumed reservations + incoming) < (100 - buffer_percent) * limit`, plus `headroom_bytes`. The PI pool checks its own `headroom_bytes`. The frozen selection and fallback reason live in `spec.backend.managed_storage`. An identical resend reuses them. A new `campaign_id` selects again.

![Home quota usage on one day shows persistent assets, files outside the controller root, the reserved free buffer, and remaining room.](../assets/home-quota.svg)

This chart shows one measurement from one day. Run `scripts/hpc-storage status` to read the current numbers.

## Keep inputs on Unity

Models, runtimes, images, and datasets stay on Unity between campaigns. The controller places each persistent asset under the home root first, then under the PI root when home has no room, or returns HTTP 503 if neither fits ([ADR 0019](../../.superlinear/architecture/adr/0019-home-first-assets-and-idle-retirement.md)).

![Persistent assets move between the home root, the PI root, and private Drive, while attempt results move to Drive or local storage.](../assets/asset-lifetime.svg)

`asset_idle_seconds` defaults to `0`, which turns off both promotion from scratch and retirement to Drive. Removing delivered results from Unity also stays off until you set `automatic_reclaim: true` or run explicit `--apply`. To retire unused assets after 15 days, run:

```bash
scripts/hpc-storage policy --asset-idle-days 15
```

Retirement requires the private rclone layout and free controller disk space for one temporary copy when backing up a Unity-only asset. If the Drive copy cannot be verified, the asset stays on Unity and `events.jsonl` records an `asset-retired` event with the reason. An asset named by an unfinished campaign never retires.

To pin a file already on Unity without moving bytes off the cluster, run:

```bash
python3 -m controller.asset_store WEIGHTS --kind model --squashfs --from-unity /home/operator/build/weights.sqsh
```

Use `--squashfs` for a directory packed with `mksquashfs`. In container mode, the job mounts that file read-only at `/hpc-assets/<NAME>` and `HPC_ASSET_<NAME>` names that directory, so no extraction or `storage_bytes` is needed. In shell mode, the controller mounts nothing and `HPC_ASSET_<NAME>` is the path of the squashfs image file.

### Move existing entries

Set `UNITY_HPC_DATA` to the running service data directory. Confirm that eligible home and PI paths are dedicated, operator-owned persistent directories readable on compute nodes, and check both quotas in the Storage index. Keep original catalog entries and local files until you verify the new bindings.

1. Publish selected pins from the controller checkout. Then verify private Drive backups and activate the entries in one settings update. Omit `--backup example-project` for Unity alone. `--backup` requires the private rclone layout.

```bash
python3 -m controller.asset_store IMAGE RUNTIME WEIGHTS
python3 -m controller.asset_store IMAGE RUNTIME WEIGHTS --backup example-project --activate
```

2. Submit a new campaign with the same pins and verify its outputs. Resending an accepted campaign keeps its original bindings. Keep local sources that any unfinished campaign or other project still needs.
3. To roll back, restore the original catalog entries and matching files before reverting the service. Keep the current controller until campaigns with Unity bindings finish.

The command checks quota and reserves bytes while copying. It copies inside Unity when a verified copy exists in home, PI, or scratch, and uploads only missing files to `<root>/asset-cache/<sha256>` through a private temporary file. It never deletes controller-host files and never overwrites a conflicting object. Activation replaces `path` with `"source": "unity"` and `"location": "home"` or `"pi"`, removes the same digest from the other persistent root when unused, and records `backup.project_id` and `backup.file_id` under `assets/<sha256>` when `--backup` is given. Acceptance restores a missing Unity file by streaming from Drive without keeping a local copy.

## Edit storage limits and cleanup delays

Read live numeric settings with `scripts/hpc-storage policy`, or change selected values by flags or a JSON file:

```sh
scripts/hpc-storage policy --home-buffer-gb 30 --cache-grace-hours 0 --idle-seconds 0 --retention-seconds 0
scripts/hpc-storage policy --home-buffer-percent 10
scripts/hpc-storage policy > storage-policy.json
scripts/hpc-storage policy --file storage-policy.json
```

`--home-buffer-gb` sets `home_headroom_bytes` in decimal GB and sets `home_buffer_percent` to `0`. `--home-buffer-percent` sets `home_headroom_bytes` to `0` and requires usage strictly below the threshold. If a JSON file sets both positive, both checks apply. Headroom edits update the matching Storage index pool. The controller validates the full patch before saving. Paths, credentials, lease identity, and project settings stay outside this interface. Editing the file alone does not change the service.

`scratch_idle_seconds` waits after obligations clear. `reclaim_grace_hours` gates source snapshot age. `result_retention_seconds` freezes at acceptance. `asset_idle_seconds` governs persistent inputs separately so results can leave while inputs stay. `poll_seconds` sets the pass interval. `scratch_margin_seconds` protects running jobs without adding cleanup delay. Change scratch headroom and margin while the lease is idle. Set `automatic_reclaim: true` in backend settings to remove delivered Unity results after their frozen retention using the same checks as explicit reclamation. A failed check keeps the Unity copy and records the reason in `result_archives`.

## Automatic scratch allocation and release

Set `automatic_scratch: true` with managed storage and a persistent Storage index pool that defines `remote_root`. Keep the scratch pool dedicated to one allocation. The controller writes the lease record, placement, and index settings together in `backend.json`. Keep a protected backup of that file for rollback, and never copy lease records between hosts.

- To start without a lease, set `scratch.eligible: false`, omit the scratch pool from `storage_index.pools`, and set a template anchor on the site filesystem such as `/scratch4/workspace/operator-template`, its `controller` child, `expires_at: 1`, and `margin_seconds` of at least `86400`.
- Planning, invalid declarations, and identical resends cannot allocate. The first new valid submission calls `ws_allocate` for 30 days under `campaigns.lock` and checks site listing, ownership, private directory, and lease marker before probing assets and quotas. A quota refusal can leave an idle lease. Overlapping submissions reuse it.
- An existing eligible allocation stays manual and protected. After independent cleanup, authorize handover on the service host and name every protected campaign:

```sh
python3 -m controller.scratch_lease --approve-manual ANCHOR --inode INODE --expiry EPOCH --reclaimed CAMPAIGN ...
```

  The command verifies reclamation, live owner, identity, and expiry, and pins both path and expiry. An expired, absent manual allocation can be replaced on demand after obligations settle.
- When an automatic lease expired and the site confirms that the workspace is gone, the controller ends the lease, also if a result still held it. The next submission obtains a new allocation. The controller cannot recover files from the old path: a result that it did not copy in time ends as `empty`, and its task fails. Cancel a campaign that still waits for work on the old path.
- Inspect `scratch_lease` in `GET /api/v1/backend` or `unity_backend`. Pending allocation or release reconciles by name and identity. Preserve unrecognized data. Never fabricate a scratch marker, and never retry an unclear allocation under a new name.
- Renew near expiry on the same path before the margin. New admissions read the updated expiry. Queued scripts keep the last-start deadline set at submission.
- Automatic mode defaults `scratch_idle_seconds`, `reclaim_grace_hours`, and `result_retention_seconds` to `0` unless explicitly set. Release requires terminal campaigns and attempts, verified, reclaimed, or empty results (no recovery copy of a Drive project), no active upload, transfer, scan, or reclamation, no unknown files, mismatched outputs, or missing receipts, and no scratch asset waiting for its persistent copy. The asset hold and idle delay end near lease expiry. `ws_release` runs without permanent deletion and preserves home or PI results, the journal, recovery copies, and Drive. The next submission obtains a new allocation.

## Project result storage

Set `project_id` and optional `result_storage` on each campaign. Acceptance freezes the choice in `spec.backend.managed_storage.result_storage`. Identical resends keep that choice. Use a new `campaign_id` to change it.

| Preference | Publication and reads |
| --- | --- |
| `auto` or omitted | Google Drive when a Drive folder is configured, otherwise controller-local. A Drive outage leaves uploads pending. |
| `gdrive` | Requires a configured Drive folder. Reads verify each requested object against its frozen receipt. |
| `local` | Keeps verified files on the controller host. Needs no Drive credentials or connectivity. |

Omit `managed_storage.drive` for a local-only setup, or supply only `retention_seconds`. On the default cluster, unmanaged campaigns keep local retrieval and reject explicit `gdrive`. On another cluster, they [use the same Drive](../guides/clusters.md#results-in-google-drive).

## Transfers and recovery

Active jobs use `<scratch>/campaigns/<campaign>/` and share their output path across retries. Home and PI stage `<root>/results/<campaign>/<task>/a<attempt>/<relative file>`. Budget controller disk space for in-flight attempt copies, checkpoint recovery, and temporary downloads. Local storage keeps the verified attempt directory. New Drive publications remove ordinary transfer files after committing verified Drive receipts. Diagnostics stay local. Retries wait for previous attempt collection. Read `result_archives` in campaign detail, or `GET /api/v1/campaigns/<id>?include_files=true` for manifests, hashes, and Drive IDs.

| State | Meaning and next action |
| --- | --- |
| `pending` | Preserve scratch. Check the error, capacity, and lease. |
| `staged` | Result directory verified on Unity. Local retrieval retries independently of compute. |
| `protected` | Drive projects only. Staging failed and a verified local recovery copy exists. The error gives the cause. Restore capacity to retry, or review and run `--use-recovery`. |
| `empty` | No selected files existed, or the site removed scratch before the copy (see the error). Check scheduler outcome and missing outputs. |
| `local_verified` | Controller-local publication verified. Include the attempt directory in controller backups. When staging fails, the controller copies from scratch directly, and the `result-archive` event gives the cause. |
| `local` | Local copy verified. Drive upload is pending or retrying. |
| `blocked` | Drive reported a conflict, invalid input, or verification failure. Keep all copies. |
| `verified` | All selected Drive files verified. Retention and cleanup approval still apply. |
| `reclaimed` | The operator or `automatic_reclaim` removed the Unity copies. The published destination remains available. |

A verified Route B receipt still needs confirmation through its cluster. When that login is closed or the campaign has no lane, the Drive pass leaves the record queued and skips the local file checks. Later uploads can still run. An interrupted Route B upload can fall back to the controller using the same Drive ID.

With explicit approval to use a protected local copy, run `python3 -m controller.result_archive CAMPAIGN TASK ATTEMPT --use-recovery` on the controller. The recovery copy of a Drive project always requires manual cleanup review. With `local` results the verified controller copy is the final result, so it needs no review. Never move an in-flight attempt.

### Private project archives

Pin one private My Drive `unity_experiments` folder and configure a local Google Drive rclone remote on Linux with Drive SHA-256, ownership, permissions, and original ID support. Set `{"folder_id":"REPLACE_WITH_DRIVE_FOLDER_ID","rclone_remote":"research","direct":false,"retention_seconds":604800}` in `managed_storage.drive`. This mode uses route A only and requires a stable `project_id` on each campaign.

To use the controller layout, provision private `projects/`, `campaigns/`, and `results/` folders under the pinned root, then publish `_catalog/controller-layout-v1.json` last containing `{"version":1}` plus one LF byte. Keep the marker in place. Missing folders or conflicting markers block publication. Results go to `results/<campaign_id>/<task_id>/a<attempt>/files/<relative path>` with `manifest.json` written last. Roots without the marker use `<project_id>/campaigns/<campaign_id>/<task_id>/a<attempt>/`. For migration, stop writers, upgrade clients, check campaign ID collisions across projects, move campaign folders into `results/` and project folders into `projects/`, keep `_catalog/` and `_unmapped/` at root, preserve all IDs and manifests, publish the marker, and verify.

To restore, download the manifest by its recorded ID, check folder and attempt, and restore each file by ID into a fresh directory verifying size and SHA-256. Preserve the journal independently. After resolving a conflict on a blocked attempt, run `python3 -m controller.result_archive CAMPAIGN TASK ATTEMPT --retry-drive`.

Run `drive_catalog` from the plugin directory with private settings and rclone configuration after active transfers finish:

```sh
python3 -m controller.drive_catalog projects
python3 -m controller.drive_catalog init retrieval-study
python3 -m controller.drive_catalog verify
python3 -m controller.drive_catalog files retrieval-study
python3 -m controller.drive_catalog duplicates
python3 -m controller.drive_catalog --inventory-sha256 "$INVENTORY_DIGEST" restore "$SOURCE_ID" ./recovered.bin
```

Only `init` writes to Drive. It creates `project.json` with roles `campaigns`, `datasets`, `assets`, `studies`, and `legacy`. Role folders appear on first publication. `_catalog/` holds historical `projects.json`, `inventory.csv`, and `migration-history/`. Use `files _unmapped` for unmapped rows, and keep an external copy of the inventory digest. `verify` checks the pinned root, permissions, identities, sizes, and hashes. `restore` reads the selected byte range, checks SHA-256, and writes a fresh local path without extracting tar members. `drive_catalog` removes no file and never changes sharing. Keep originals until an owner-specific review authorizes cleanup.

### Google API transport and credentials

Without `rclone_remote`, Google API routes upload to one folder using pre-generated Drive IDs. Route B (Unity credentials) falls back to route A (controller credentials) on availability or authentication errors without copying credentials. Conflicts or digest failures stop the transfer.

On each transfer host, keep credentials only in private `~/.secrets/clouds/gdrive/` with mode `0700` on every directory from `.secrets` down and `0600` on regular files (`client_secret.json` with `token.json`, or `service-account.json`). Symlinks, extra links, wrong owners, and unsafe modes fail closed. Install `google-api-python-client`, `google-auth`, `google-auth-httplib2`, and `httplib2` in the transfer interpreter (Unity runs isolated Python). Never put keys or tokens in campaign JSON, project files, arguments, logs, archives, backups, or shared storage. Restrict jobs to trusted code. Unity home snapshots can include credentials, and the controller never manages those snapshots.

## Reclamation and rollback

Review one terminal attempt with `python3 -m controller.result_archive CAMPAIGN TASK ATTEMPT`. Only after explicit approval, add `--apply` to reverify the destination (restoring Drive files into a private temporary directory, or hashing the local copy) and remove matching selected files from the result directory and the final attempt's scratch output. Other scratch files, logs, shared assets, recovery copies, historical trees, and unknown files stay untouched. `scripts/hpc-storage --pool NAME reclaim` covers only unused source snapshots. Neither command authorizes historical cleanup, and a completed campaign is not cleanup authority.

For rollback, pause admission, keep the campaign journal and all roots, drain managed transfers, and restore previous settings for new work. Keep a controller that understands the frozen archive layout until every managed campaign and archive finishes.

## Storage index

Answer space questions from the Storage index (`storage-index.db`), never from `du`, `find`, or `ncdu` over an allocation. Configure multiple quotas in `storage_index.pools` (see [Operator settings](#operator-settings)). Legacy top-level `roots` and `quota_path` form the `pi` pool. List only directories you own, and never scan other users' folders. Personal pools report bytes outside measured roots. Shared pools estimate other users' bytes by subtraction.

Default settings are `headroom_bytes` 150 GiB, `growth_limit_bytes` 50 GiB per day, `scan_hours` 24, `depth` 3, `threads` 16, `reclaim_grace_hours` 48 (`0` for automatic scratch), and `auto_reclaim` `false` (must stay `false` while `managed_storage` is on). The controller's `remote_root` and managed roots (`home`, `pi`, `scratch`) have storage class `controller`. Operator-mapped paths in `storage_index.classes` are `runtime`, `model-cache`, `dataset`, or `scratch`. Unnamed items are `unclaimed`.

Every 30 minutes the controller reads each pool quota with `df` for home and PI, or the user's `squota` row for scratch when the mount reports its whole size. Every `scan_hours` it runs a detached parallel scan on the login node with `nice`.

| Command | Route and effect |
| --- | --- |
| `scripts/hpc-storage [--pool NAME] status` | `GET /api/v1/storage?pool=NAME` returns quota, owned and other bytes, classes, largest items, weekly growth, removable bytes, warnings, and summary. |
| `scripts/hpc-storage ls PATH` | `GET /api/v1/storage?path=<folder>` lists the indexed children of one folder. |
| `scripts/hpc-storage scan` | `POST /api/v1/storage/scan` starts a scan now (202). |
| `scripts/hpc-storage [--pool NAME] reclaim [--apply]` | `POST /api/v1/storage/reclaim` lists unused source snapshots with `apply: false`, or starts removal with `--apply` (202) after approval. Never removes results. A removal without a result after five hours is recorded as failed. |

`unity_doctor` and the `storage-warning` event report free space below `headroom_bytes`, fast growth, or an index older than three scan periods.

## Placement without managed storage

When `managed_storage` is empty, set `storage_locations` in backend settings to an ordered list of operator-owned locations, each with `path`, `quota_anchor`, `quota_pool`, `headroom_bytes`, and `job_io`. Set `job_io: false` to exclude a location. Omit `storage_locations` and set `remote_root` to use one fixed root.

Verify compute-node access and permitted job I/O before marking a location eligible. A login-node quota reading alone cannot establish either. Use one stable `quota_pool` and `headroom_bytes` for paths that share one quota, and budget for outside writers, quota lag, and unfinished pre-placement campaigns.

Declarations set `storage_bytes` for peak upload, extracted bundle, logs, outputs, and checkpoints across concurrent tasks. Under `campaigns.lock`, acceptance checks free space at eligible anchors, subtracts `headroom_bytes` and active reservations in that pool, and selects the first location that fits. The chosen root (`spec.backend.remote_root`) and full reservation stay bound until the campaign ends, including across retries, uncertain attempts, restarts, and settings changes. Keep anchors and campaign directories in place until completion. Each root keeps its own source cache.

An unreadable quota or unusable path does not qualify. If no location fits, acceptance returns HTTP 503 with nothing reserved. Resend the same declaration when space frees up. The Planner stays read-only and never probes Unity. Placement covers controller-owned staging, logs, and outputs. Moving a model cache, runtime, or dataset requires checking its owner and consumers first.
