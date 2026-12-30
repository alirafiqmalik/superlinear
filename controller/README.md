# Controller module map

See [architecture](../.superlinear/architecture/ARCHITECTURE.md) for the order of operations and [the campaign reference](../docs/reference/backend-campaigns.md) for the HTTP contract.

| Module | Responsibility |
|---|---|
| **Campaign** | |
| [`campaign_contract.py`](campaign_contract.py) | Validate declarations and inventory the experiment bundle. |
| [`campaign_store.py`](campaign_store.py) | Open the campaign journal and commit each operation in one transaction. |
| [`campaign_lifecycle.py`](campaign_lifecycle.py) | Decide task transitions, attempt outcomes, and campaign state. |
| [`campaign_planner.py`](campaign_planner.py) | Check hardware fit and policy limits, then rank eligible partitions. |
| [`campaigns.py`](campaigns.py) | Accept campaigns, run the Worker, and handle cancellation. |
| [`staging.py`](staging.py) | Claim campaigns, run Stagers, and recover interrupted uploads. |
| [`hardware_class.py`](hardware_class.py) | Compare fingerprints, device bindings, and retrieved attestations. |
| [`attestation.py`](attestation.py) | Record assigned GPUs and check them before the command runs. |
| [`gpu_idle.py`](gpu_idle.py) | Stop a job at the GPU idle limit and write evidence. |
| **Storage** | |
| [`bundle_storage.py`](bundle_storage.py) | Publish and verify immutable bundle objects and build staging archives. |
| [`storage_placement.py`](storage_placement.py) | Select an unmanaged location by quota pool and free space. |
| [`managed_storage.py`](managed_storage.py) | Reserve scratch and result space and check lease coverage. |
| [`managed_assets.py`](managed_assets.py) | Resolve asset pins, verify cached files, and prepare job bindings. |
| [`asset_store.py`](asset_store.py) | Import, restore, promote, and retire persistent assets. |
| [`scratch_lease.py`](scratch_lease.py) | Coordinate scratch allocation and release with the saved settings. |
| [`scratch_site.py`](scratch_site.py) | Check ownership and inventory on Unity and run site commands. |
| [`storage_policy.py`](storage_policy.py) | Read and update numeric storage limits and cleanup delays. |
| [`storage_index.py`](storage_index.py) | Record quotas and scans, report growth, and reclaim unused snapshots. |
| [`storage_scan.py`](storage_scan.py) | Measure owned roots on the login node without following symlinks. |
| **Results** | |
| [`result_archive.py`](result_archive.py) | Coordinate managed snapshots, retrieval, publication, and reclamation. |
| [`result_snapshot.py`](result_snapshot.py) | Inspect and stage selected files on Unity. |
| [`checkpoint_recovery.py`](checkpoint_recovery.py) | Preserve verified checkpoints while tasks run. |
| [`project_results.py`](project_results.py) | List recorded attempts and verify individual artifact reads. |
| [`drive_catalog.py`](drive_catalog.py) | Inventory, verify, and restore private Drive archives. |
| [`drive_layout.py`](drive_layout.py) | Organize and verify Drive files by project and attempt. |
| [`drive_transfer.py`](drive_transfer.py) | Select a transfer route and coordinate uploads, verification, and restores. |
| [`drive_transfer_remote.py`](drive_transfer_remote.py) | Run the standalone Drive transfer protocol. |
| **Cluster** | |
| [`clusters.py`](clusters.py) | List the configured clusters and select the one that a thread serves. |
| [`cluster_access.py`](cluster_access.py) | Check SSH identity, run remote commands, and transfer files. |
| [`campaign_slurm.py`](campaign_slurm.py) | Stage source, build job scripts, submit, observe, cancel, collect, and survey Slurm. |
| [`allocation.py`](allocation.py) | Read the hour limits from the Slurm survey, calculate the cost of a task, and fit it to the free hours. |
| [`catalog.py`](catalog.py) | Save the Slurm survey and decide Catalog freshness and refresh times. |
| [`cluster_session.py`](cluster_session.py) | Manage the login-node tmux session for telemetry samples. |
| [`telemetry.py`](telemetry.py) | Schedule telemetry collection and synchronize the local archive. |
| [`usage.py`](usage.py) | Compare project resource requests with Slurm records and GPU evidence. |
| [`unity_usage_email.py`](unity_usage_email.py) | Read the account-wide Unity report from a configured mailbox. |
| **Interfaces** | |
| [`serve.py`](serve.py) | Start and stop the service and handle HTTP connections. |
| [`http.py`](http.py) | Route HTTP requests and format responses. |
| [`mcp_tools.py`](mcp_tools.py) | Define MCP tools and call the controller's HTTP handlers. |
| [`campaign_cli.py`](campaign_cli.py) | Send campaign and result requests for `scripts/hpc-campaign`. |
| [`storage_index_cli.py`](storage_index_cli.py) | Send Storage index requests for `scripts/hpc-storage`. |
| [`storage_cli.py`](storage_cli.py) | Inspect, import, and retire local archives and sweep orphan bundle objects. |
| [`events.py`](events.py) | Append controller activity to the event log. |
