# Controller module map

> Mirror of [`controller/README.md`](../../controller/README.md) — edit the canonical source outside `.superlinear/`.

See [architecture](../../ARCHITECTURE.md) for the order of operations and [the campaign reference](../../docs/reference/backend-campaigns.md) for the HTTP contract.

| Module | Responsibility |
|---|---|
| **Campaign** | |
| [`campaign_contract.py`](../../controller/campaign_contract.py) | Validate declarations and inventory the experiment bundle. |
| [`campaign_store.py`](../../controller/campaign_store.py) | Open the campaign journal and commit each operation in one transaction. |
| [`campaign_lifecycle.py`](../../controller/campaign_lifecycle.py) | Decide task transitions, attempt outcomes, and campaign state. |
| [`campaign_planner.py`](../../controller/campaign_planner.py) | Check hardware fit and policy limits, then rank eligible partitions. |
| [`campaigns.py`](../../controller/campaigns.py) | Accept campaigns, run the Worker, and handle cancellation. |
| [`staging.py`](../../controller/staging.py) | Claim campaigns, run Stagers, and recover interrupted uploads. |
| [`hardware_class.py`](../../controller/hardware_class.py) | Compare fingerprints, device bindings, and retrieved attestations. |
| [`attestation.py`](../../controller/attestation.py) | Record assigned GPUs and check them before the command runs. |
| [`gpu_idle.py`](../../controller/gpu_idle.py) | Stop a job at the GPU idle limit and write evidence. |
| **Storage** | |
| [`bundle_storage.py`](../../controller/bundle_storage.py) | Publish and verify immutable bundle objects and build staging archives. |
| [`storage_placement.py`](../../controller/storage_placement.py) | Select an unmanaged location by quota pool and free space. |
| [`managed_storage.py`](../../controller/managed_storage.py) | Reserve scratch and result space and check lease coverage. |
| [`managed_assets.py`](../../controller/managed_assets.py) | Resolve asset pins, verify cached files, and prepare job bindings. |
| [`asset_store.py`](../../controller/asset_store.py) | Import, restore, promote, and retire persistent assets. |
| [`scratch_lease.py`](../../controller/scratch_lease.py) | Coordinate scratch allocation and release with the saved settings. |
| [`scratch_site.py`](../../controller/scratch_site.py) | Check ownership and inventory on Unity and run site commands. |
| [`storage_policy.py`](../../controller/storage_policy.py) | Read and update numeric storage limits and cleanup delays. |
| [`storage_index.py`](../../controller/storage_index.py) | Record quotas and scans, report growth, and reclaim unused snapshots. |
| [`storage_scan.py`](../../controller/storage_scan.py) | Measure owned roots on the login node without following symlinks. |
| **Results** | |
| [`result_archive.py`](../../controller/result_archive.py) | Coordinate managed snapshots, retrieval, publication, and reclamation. |
| [`result_snapshot.py`](../../controller/result_snapshot.py) | Inspect and stage selected files on Unity. |
| [`checkpoint_recovery.py`](../../controller/checkpoint_recovery.py) | Preserve verified checkpoints while tasks run. |
| [`project_results.py`](../../controller/project_results.py) | List recorded attempts and verify individual artifact reads. |
| [`drive_catalog.py`](../../controller/drive_catalog.py) | Inventory, verify, and restore private Drive archives. |
| [`drive_layout.py`](../../controller/drive_layout.py) | Organize and verify Drive files by project and attempt. |
| [`drive_transfer.py`](../../controller/drive_transfer.py) | Select a transfer route and coordinate uploads, verification, and restores. |
| [`drive_transfer_remote.py`](../../controller/drive_transfer_remote.py) | Run the standalone Drive transfer protocol. |
| **Cluster** | |
| [`clusters.py`](../../controller/clusters.py) | List the configured clusters and select the one that a thread serves. |
| [`cluster_access.py`](../../controller/cluster_access.py) | Check SSH identity, run remote commands, and transfer files. |
| [`campaign_slurm.py`](../../controller/campaign_slurm.py) | Stage source, build job scripts, submit, observe, cancel, collect, and survey Slurm. |
| [`allocation.py`](../../controller/allocation.py) | Read the hour limits from the Slurm survey, calculate the cost of a task, and fit it to the free hours. |
| [`catalog.py`](../../controller/catalog.py) | Save the Slurm survey and decide Catalog freshness and refresh times. |
| [`cluster_session.py`](../../controller/cluster_session.py) | Manage the login-node tmux session for telemetry samples. |
| [`telemetry.py`](../../controller/telemetry.py) | Schedule telemetry collection and synchronize the local archive. |
| [`usage.py`](../../controller/usage.py) | Compare project resource requests with Slurm records and GPU evidence. |
| [`unity_usage_email.py`](../../controller/unity_usage_email.py) | Read the account-wide Unity report from a configured mailbox. |
| **Interfaces** | |
| [`serve.py`](../../controller/serve.py) | Start and stop the service and handle HTTP connections. |
| [`http.py`](../../controller/http.py) | Route HTTP requests and format responses. |
| [`mcp_tools.py`](../../controller/mcp_tools.py) | Define MCP tools and call the controller's HTTP handlers. |
| [`campaign_cli.py`](../../controller/campaign_cli.py) | Send campaign and result requests for `scripts/hpc-campaign`. |
| [`storage_index_cli.py`](../../controller/storage_index_cli.py) | Send Storage index requests for `scripts/hpc-storage`. |
| [`storage_cli.py`](../../controller/storage_cli.py) | Inspect, import, and retire local archives and sweep orphan bundle objects. |
| [`events.py`](../../controller/events.py) | Append controller activity to the event log. |
