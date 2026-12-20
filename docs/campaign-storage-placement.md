# Campaign storage placement

This document describes ordered placement for job-capable roots. The separate [managed storage contract](managed-campaign-storage.md) defines active scratch, personal-first retained results, shared assets, and archive recovery.

Choose a storage location for each new campaign before the controller accepts it. Prefer the first location that supports Slurm job I/O and can fit the campaign's peak writes. Record the chosen root and reservation with the campaign so every task and attempt finds the same inputs, receipts, logs, and outputs.

## What this solves

**Storage placement** chooses where new campaigns write. The need for a preferred directory and fallback makes this the primary problem.

**Live rebalancing** moves a campaign after it has started. Existing Slurm scripts and uncertain submission intents already name paths, so moving those paths would need a separate migration protocol.

**Retention and reclamation** recover space from copies that are no longer needed. Finished campaigns and verified backups make files eligible for cleanup. Quota pressure alone supplies no evidence that a file is disposable.

## Placement policy

1. The operator configures an ordered list of owned, job-capable locations. Each entry has a campaign root, an existing quota anchor, a stable quota pool name, a headroom floor in bytes, and a job I/O flag. Directories sharing one allocation use the same pool name and headroom. Configure Unity home as ineligible for campaign job I/O. Unity's storage guide assigns home to initialization files and `/work` to jobs. [Unity storage guide](https://docs.unity.rc.umass.edu/documentation/cluster_specs/storage/#storage-summary-and-mountpoint-table)
2. A new campaign using placement declares `storage_bytes`. Count the peak of temporary archive and extracted input bytes, logs, outputs, and checkpoints the tasks will write under the campaign root. Sum the space that can coexist across parallel tasks. Large external datasets and model caches remain the runner's responsibility.
3. Under the campaign lock, the controller checks free space at eligible anchors and subtracts the configured headroom and reservations of its unfinished campaigns in that quota pool. It chooses the first location with enough remaining capacity. The full active estimate stays reserved, which can be conservative once its files start occupying real space or when the root already has the source cached. Each candidate probe is bounded, and concurrent acceptance and cancellation can wait for these probes.
4. The campaign journal records the selected remote root and the reservation in the same acceptance. Staging checks that root again before writing. An idempotent resend returns the existing placement. Reconciliation and result retrieval keep using the frozen root, including after configuration changes and restarts. A campaign that can still retry or has an uncertain attempt continues to reserve capacity.
5. An unreadable quota or unusable path cannot qualify. If no location fits, acceptance reports the capacity problem and the caller can resend the declaration later. The existing Planner stays read-only and checks hardware compatibility. Omitting storage locations preserves the single-root backend contract.

Example with two job-capable pools. The preferred pool reports 40 GB free with a 10 GB headroom floor. A campaign reserving 20 GB fits. A concurrent 15 GB campaign sees 10 GB of unreserved capacity and falls back if the second pool can fit it. Two roots under one shared allocation draw against the same capacity in this calculation.

## Terms that change the design

| Term | Meaning here | What to ask for and a system that uses it |
| --- | --- | --- |
| 1. Job I/O eligibility | A location must be appropriate for the task's writes before capacity or preference matters. This names the choice between home and work storage. | Filter candidates by workload and site policy before ranking them. [Unity storage guide](https://docs.unity.rc.umass.edu/documentation/cluster_specs/storage/#storage-summary-and-mountpoint-table) |
| 2. Storage placement | Select a location once for new work, based on the consumer's requirements. This names the preferred directory and fallback. | Choose the first eligible location and persist that selection. Kubernetes selects storage that fits the consumer's scheduling constraints. [Kubernetes volume binding](https://kubernetes.io/docs/concepts/storage/storage-classes/#volume-binding-mode) |
| 3. Quota pool | Several paths can draw from one aggregate limit. This names the three owned roots under one PI allocation. | Charge every root sharing an allocation to one pool. Kubernetes aggregates resource consumption across objects in one namespace. [Kubernetes ResourceQuota](https://kubernetes.io/docs/concepts/policy/resource-quotas/) |
| 4. Headroom | Leave a minimum number of free bytes after placement. This gives a concrete meaning to approaching the quota. | Configure a free-space floor per pool and leave it available for unplanned writes. [Elasticsearch disk watermarks](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/cluster-level-shard-allocation-routing-settings#disk-based-shard-allocation-settings) |
| 5. Storage request | A workload declares how much disk space it expects to need. This is how placement decides whether a new campaign fits. | Estimate peak space while staging, tasks, and retries can coexist. [Kubernetes ephemeral storage requests](https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/#local-ephemeral-storage) |
| 6. Reservation | Capacity promised to an admitted campaign stays counted while the campaign can still write. This prevents two parallel campaigns from claiming the same free bytes. | Reserve the request before handing work to Slurm and derive release from terminal campaign state. [Kubernetes Reserve and Unreserve](https://kubernetes.io/docs/concepts/scheduling-eviction/scheduling-framework/#reserve) |
| 7. Admission control | Accept new work only when it satisfies the configured resource constraints. This names what happens when neither preferred nor fallback storage fits. | Return a capacity error before staging and allow an identical later request. [Kubernetes ResourceQuota admission](https://kubernetes.io/docs/concepts/policy/resource-quotas/#how-kubernetes-resourcequotas-work) |
| 8. Binding | Record the location selected for the consumer as part of acceptance. This keeps retries and artifact retrieval on the right directory. | Commit the location and reservation with the accepted campaign. [Kubernetes Bind](https://kubernetes.io/docs/concepts/scheduling-eviction/scheduling-framework/#bind), [SQLite transactions](https://www.sqlite.org/lang_transaction.html) |
| 9. Quota observation | Filesystem free space at an anchor describes the capacity visible there at a point in time. This names the reading that determines whether home or work can fit the request. | Verify that the anchor reports the intended allocation and treat an unavailable observation as unknown. [Unity disk quotas](https://docs.unity.rc.umass.edu/documentation/managing-files/quotas/#check-quota-usage) |
| 10. Reachability-based reclamation | Delete a copy only after checking what still references it. This names the finished-campaign cleanup backed by recoverability evidence. | Keep active references pinned and verify retained data before reclamation. [restic snapshot removal and pruning](https://restic.readthedocs.io/en/stable/060_forget.html) |

## Neighboring designs

**Container orchestration.** Kubernetes separates feasibility, reservation, and binding. Those steps transfer directly to campaign acceptance. Kubernetes can make shared placement decisions across many workloads in its control plane. This feature sees one controller's journal, so it cannot reserve bytes against another controller or unrelated Unity users. Use admission control, reservations, and binding from this design. [Kubernetes Scheduling Framework](https://kubernetes.io/docs/concepts/scheduling-eviction/scheduling-framework/)

**Distributed databases.** Elasticsearch uses disk watermarks to protect a free-space floor. That gives the operator an explicit fallback threshold. Elasticsearch can also move its own shards. Slurm jobs may keep their original paths and continue writing after an SSH reply is lost, so existing campaign locations stay bound. Use headroom and capacity thresholds from this design. [Elasticsearch disk-based allocation](https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/cluster-level-shard-allocation-routing-settings#disk-based-shard-allocation-settings)

**Backup systems.** restic separates snapshot retention decisions from pruning stored bytes and verifies repository integrity. Apply the same distinction to controller uploads, retrieved outputs, and published snapshots. A Drive copy verifies the content it lists. It supplies no evidence that a live task has released a local file. Use reachability and verified recovery from this design. [restic retention and integrity](https://restic.readthedocs.io/en/stable/060_forget.html)

## Decisions for a Unity deployment

- Verify compute-node accessibility and permitted job I/O before marking a location eligible. A login-node quota reading alone cannot establish either fact.
- Use stable quota pool names. Budget for outside writers, quota reporting lag, and unexpected write growth. The controller's journal reservation is an admission rule and the filesystem enforces the actual quota.
- Account for expected writes from unfinished campaigns accepted before placement when choosing the initial headroom. The fixed-root contract has no reservation to carry forward.
- Keep the owned anchor and campaign directories in place through the end of the campaign. Each storage root has its own source cache. A bundle used on two roots can occupy space on both.
- A placement controls controller-owned staging, logs, and outputs. Moving a configured model cache, runtime, or dataset requires identifying its owner and every consumer first.
- Retain outputs and recovery evidence for finished campaigns according to the backup policy. Check digests and restore representative data before removing historical copies. Keep site paths and thresholds in operator settings.

## Revised request

Add quota-aware storage placement for new campaigns. Prefer the first operator-owned location that permits job I/O and can fit the declared peak storage request after headroom and active reservations. Fall back to the next eligible quota pool. Bind the location and reservation in the campaign journal before staging. Keep existing paths stable across retries and restarts. Use verified retention and cleanup to reclaim finished-campaign copies. On Unity, reserve home for initialization files and apply campaign placement to job-capable storage.
