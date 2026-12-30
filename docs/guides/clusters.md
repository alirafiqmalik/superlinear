# Add a cluster

One controller can serve several Slurm clusters. Each cluster needs settings and no code.
The cluster in `backend.json` is the default cluster. A campaign that names no `cluster` goes there.

## Prepare the login

1. Add an SSH alias for the cluster. The alias is the [name of the cluster](../../.superlinear/agents/CONTEXT.md#cluster-and-telemetry) in declarations and settings.
2. If the cluster asks for a password or a second factor, [open a login](ssh-access.md#use-a-cluster-with-a-manual-login).
3. Create the workspace directory on the cluster. Its name must be `<alias>-controller-workspace`, because two clusters can share one file system.

## Send the settings

Send the first settings with `cluster` in the query. They must contain `account`. This example uses the partitions of NCSA Delta. Replace the account and the path.

```sh
curl --fail-with-body -X PATCH 'http://127.0.0.1:8300/api/v1/backend?cluster=delta' --data @- <<'JSON'
{
	"account": "example-delta-gpu", "qos": "example-delta-gpu", "manual_login": true, "billing_units_per_hour": 1000,
	"remote_root": "/work/example/delta-controller-workspace",
	"allowed_partitions": ["gpuA40x4", "gpuA100x4"], "cpu_partitions": [],
	"gpu_models": [
		{"gpu_type": "nvidia_a40", "feature": null, "expected_gpu_name": "NVIDIA A40", "expected_gpu_memory_mb": 46068},
		{"gpu_type": "nvidia_a100", "feature": null, "expected_gpu_name": "NVIDIA A100-SXM4-40GB", "expected_gpu_memory_mb": 40960}
	]
}
JSON
```

The controller starts to serve the cluster immediately. The other clusters continue without a restart.
The same request changes the settings later. The [settings reference](../reference/backend-campaigns.md#backend-settings) gives each key.

| Property of the cluster | Setting |
|---|---|
| Slurm accepts only a QOS with the name of the account | Set `qos` to that name. |
| The nodes have no feature that names the GPU model | Set `feature` to `null` in each GPU model. |
| The account has a number of hours | Set `billing_units_per_hour`, so that the [remaining hours](../reference/backend-campaigns.md#remaining-hours) agree with the tool of the site. For NCSA Delta it is 1000. |
| The account cannot run jobs without a GPU | Set `cpu_partitions` to `[]`. The plan then refuses such a task. |
| A partition holds more than one GPU model | Put each model of the partition in `gpu_models`, or leave the partition out. |

`expected_gpu_name` and `expected_gpu_memory_mb` are the values that `nvidia-smi` reports in a job. If they differ, the job ends with exit 86 before the command starts, and the `error` of the task gives the reported name or memory.

The programs that the controller adds to a job need `python3` 3.6 or later on the compute node.

## Check the cluster

```sh
curl --fail-with-body -X POST 'http://127.0.0.1:8300/api/v1/backend/probe?cluster=delta&summary=true' --data '{}'
curl --fail-with-body 'http://127.0.0.1:8300/api/v1/health'
```

The probe reads the partitions, nodes, and limits. `clusters` in the health reply shows the login of each cluster as `automatic`, `open`, or `closed`.
Then plan a campaign with `"cluster": "delta"`. A plan submits nothing.

## Shared models, datasets, and containers

With [managed storage](../reference/managed-campaign-storage.md), a campaign can use named containers, models, and datasets, and the controller checks the free quota before it accepts a campaign. On a cluster that is not the default one, it has two locations:

| Location | Contents | Rule |
|---|---|---|
| `scratch` | Source and run files of the campaigns | In `<alias>-controller-workspace`. It has no lease. |
| `pi` | Named assets and staged results | Clusters that share a file system can use the same directory. Then one copy serves all of them. |

Both directories must exist. `quota_anchor` is a directory that you own. The controller reads the free space at each path with the file system query (`df`). On Lustre, it also reads the user, group, and project limits with `lfs quota`, also for the pool of disks of the directory, and uses the smallest one. A soft limit counts as the limit. On NCSA Delta, `df` gives the limit of the hdd and the nvme tier together, and each tier has only half of it. If `lfs` cannot give the limits, the controller accepts no campaign there. If both locations use one quota, give them the same `quota_pool`, `quota_anchor`, and `headroom_bytes`. If two clusters share the quota, use the same `quota_pool` name on both. The controller then counts it once.

```sh
curl --fail-with-body -X PATCH 'http://127.0.0.1:8300/api/v1/backend?cluster=delta' --data @- <<'JSON'
{"managed_storage": {
	"scratch": {"path": "/work/example/operator/delta-controller-workspace", "quota_anchor": "/work/example/operator", "quota_pool": "ncsa-work", "headroom_bytes": 50000000000, "eligible": true},
	"pi": {"path": "/work/example/operator/shared-assets", "quota_anchor": "/work/example/operator", "quota_pool": "ncsa-work", "headroom_bytes": 50000000000, "eligible": true}
}}
JSON
```

Then name a file that is already on the cluster. The program must see the settings of the running service in `UNITY_HPC_DATA`:

```sh
python3 -m controller.asset_store WEIGHTS --cluster delta --from-cluster /work/example/operator/weights.sqsh --kind model --squashfs
python3 -m controller.asset_store WEIGHTS --cluster deltaai --from-cluster /work/example/operator/weights.sqsh --kind model --squashfs
```

The second command finds the verified copy of the first one and copies nothing. Each cluster has its own list of names.

A container or runtime works only on one CPU type. NCSA Delta has `x86_64`, and DeltaAI has `aarch64`. Registration reads the type from an Apptainer image and takes the type of the nodes for a runtime. The controller refuses a program with the wrong type at registration, plan, and submission. If a task names partitions, the type must suit the nodes of these partitions. Another cluster cannot use the `home` or `pi` directory of the default cluster, because the default cluster removes assets there by itself.

The controller removes no asset and no staged result from these clusters by itself.

## Check storage quotas

Use `unity_storage` with `action: status`, `hpc-storage status`, or `GET /api/v1/storage`. The `quota_pools` field has one entry per configured quota pool and lists all clusters that use it. Each entry gives total, used, reserved, and free bytes. Free space is the measured available space minus current campaign reservations, with a floor of zero. Admission also applies the configured headroom.

`at` is the quota measurement time in Unix seconds. The controller reuses recent admission readings and refreshes older readings with a quota probe when a login is open. Status waits up to two seconds for probes and pauses retries for five minutes after a failed probe. With a closed login or an unavailable probe it reports the last reading or unknown values, with a note. A cluster with no configured quota pool is listed under `clusters_without_quota`.

The default cluster still reports its Storage index fields. A status request starts no scan. Pass `pool` to show one pool or `path` to inspect a folder in the default cluster's Storage index.

## Results in Google Drive

All clusters use one Google Drive: the one in `managed_storage.drive` of the default cluster, if it has an `rclone_remote`. The controller collects the results of a job, verifies them, and sends them to Drive. The cluster needs no Google credential.

- The files are in the [same layout](../reference/managed-campaign-storage.md#project-result-storage) as the results of the default cluster. The `cluster` field in `manifest.json` names the cluster.
- A campaign needs a `project_id`. To keep its results only on the controller, set `result_storage` to `local`.
- An upload continues while the login to the cluster is closed.

What the controller keeps depends on the settings of the cluster:

| | Without managed storage | With managed storage |
|---|---|---|
| Attempts that go to Drive | Only the last attempt | Each attempt that ends |
| Files that go to Drive | The declared outputs | The declared outputs and checkpoints |
| Copy on the cluster | The output directory on the cluster | Also a staged copy in `pi`, which the controller does not remove |
| Copy on the controller | Stays. Downloads use it. | Deleted after Drive verifies the upload. Downloads then read Drive. With `result_storage: local`, the copy stays and is the result. |

## Limits

- Some clusters limit the sessions of one login. NCSA permits 10. With the default settings, a lane uses at most 8. Keep `max_concurrent_stagings` at 3 or less on such a cluster.
- Automatic scratch, automatic cleanup, the Storage index, and telemetry work only on the default cluster.
- An asset of another cluster has no backup in Drive. Keep the source, or keep a copy.
- A model class belongs to one cluster. Use a new class for the same work on a different cluster.
- To stop the use of a cluster, finish or cancel its campaigns. Stop the controller, and move `clusters/<alias>/` out of the [controller directory](../reference/backend-campaigns.md#state-and-backups). If the cluster has a manual login, its campaigns then wait until you add the cluster again, and their status says so. Their local results still go to Drive. A cancel ends at once only a task that was never submitted. A task with a Slurm job, or an uncertain submission without a job ID, stays `cancelling` until you add the cluster again.
