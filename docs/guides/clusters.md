# Add a cluster

One controller can serve several Slurm clusters. Each cluster needs settings and no code.
The cluster in `backend.json` is the default cluster. A campaign that names no `cluster` goes there.

## Prepare the login

1. Add an SSH alias for the cluster. The alias is the [name of the cluster](../../CONTEXT.md#cluster-and-telemetry) in declarations and settings.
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
The same request changes the settings later. The [settings reference](../backend-campaigns.md#backend-settings) gives each key.

| Property of the cluster | Setting |
|---|---|
| Slurm accepts only a QOS with the name of the account | Set `qos` to that name. |
| The nodes have no feature that names the GPU model | Set `feature` to `null` in each GPU model. |
| The account has a number of hours | Set `billing_units_per_hour`, so that the [remaining hours](../backend-campaigns.md#remaining-hours) agree with the tool of the site. For NCSA Delta it is 1000. |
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

## Results in Google Drive

All clusters use one Google Drive: the one in `managed_storage.drive` of the default cluster, if it has an `rclone_remote`. The controller collects the results of a job, verifies them, and sends them to Drive. The cluster needs no Google credential.

- The files are in the [same layout](../managed-campaign-storage.md#project-result-storage) as the results of the default cluster. The `cluster` field in `manifest.json` names the cluster.
- A campaign needs a `project_id`. To keep its results only on the controller, set `result_storage` to `local`.
- The controller also keeps its copy of the files, and downloads use this copy.
- Only the outputs of the last attempt go to Drive.
- An upload continues while the login to the cluster is closed.

## Limits

- Some clusters limit the sessions of one login. NCSA permits 10. With the default settings, a lane uses at most 8. Keep `max_concurrent_stagings` at 3 or less on such a cluster.
- Managed storage, automatic scratch, the Storage index, and telemetry work only on the default cluster. Another cluster uses `remote_root` or `storage_locations`.
- A model class belongs to one cluster. Use a new class for the same work on a different cluster.
- To stop the use of a cluster, wait until its campaigns end. Stop the controller, and move `clusters/<alias>/` out of the [controller directory](../backend-campaigns.md#state-and-backups).
