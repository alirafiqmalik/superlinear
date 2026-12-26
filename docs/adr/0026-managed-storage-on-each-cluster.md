# Give each cluster managed storage, and share assets on one file system

Accepted on 2026-12-25. Amends [ADR 0013](0013-content-addressed-campaign-storage.md), [ADR 0019](0019-home-first-assets-and-idle-retirement.md), and [ADR 0023](0023-one-lane-for-each-cluster.md).

## Context

Containers, named models and datasets, and quota checks worked only on the default cluster, because its scratch has a lease, a special quota command, and fixed mount names.
NCSA Delta and DeltaAI have no lease. Both mount the same Lustre work file system, and a file lock of one cluster is visible on the other one.
On this file system, the normal file system query gives the project limit of all pools of disks together: 2,000 GiB. Each pool, hdd and nvme, also has its own limit of 1,000 GiB soft and 1,100 GiB hard. A directory writes to one pool, so the normal query gives two times its real limit.

## Decision

**The same managed storage, with fewer parts.** Another cluster has `scratch` without a lease and `pi` for assets and staged results. `home` does not exist there. All other code is the same as for the default cluster.

**One asset copy for clusters that share a file system.** They use the same `pi` directory. The file name is the digest, and the existing lock for each digest works across the clusters. The second registration verifies the file and copies nothing. Each cluster keeps its own names, so a change on one cluster does not affect the other.

**The quota is the smallest limit of the directory.** On Lustre, the quota probe also reads the user, group, and project limits with `lfs quota`, each also for the pool of the directory. It uses the limit with the fewest free bytes. A soft limit counts as the limit. If `lfs` gives no answer, the probe fails, so the controller accepts nothing there. Other file systems keep the normal query.

**A pool name stands for one quota on all clusters.** Reservations and the asset copies that run now are counted for each pool name over all lanes. The controller refuses settings that use one name for two different quotas. If the run files and the results use one quota, their needs are added.

**A program names its CPU type.** Registration reads the type from an Apptainer image. A runtime gets the type of the nodes in the partitions that the controller uses. The same file cannot be a program for two types. A wrong type is refused at registration, plan, and acceptance. Plan and acceptance compare it with the nodes of the partitions of each task, and they refuse a program without a type.

**No automatic removal.** Automatic cleanup stays a function of the default cluster. The controller refuses settings in which another cluster uses an asset directory of the default cluster, so no cluster can remove a file that another one needs.

## Rejected

- A quota command for each site. `lfs quota` is the same on all Lustre file systems, and it needs no site names.
- The normal file system query alone. On Lustre it can give more space than the limit of the pool of the directory.
- One list of assets for all clusters. A container for one CPU type would then appear on clusters that cannot run it.
- A shared directory without separate names. One operator could change the inputs of a different cluster.

## Consequences

- Two clusters can measure the same free bytes at the same time. Each acceptance, asset import, and replacement of a lost asset then reads the reservations of its pools again under `bundle_storage.lock` and compares them with its measurement, so only one of them can take the last free bytes. Space that other programs use is still limited only by the file system.
- An operator removes old run files and assets on these clusters. The controller only adds files there.
- Assets of these clusters have no Drive backup.
