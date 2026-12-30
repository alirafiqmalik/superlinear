# Serve each cluster in its own lane

Accepted on 2026-12-25. Amends [ADR 0009](0009-headless-campaign-controller.md), [ADR 0013](0013-content-addressed-campaign-storage.md), and [ADR 0022](0022-cluster-name-neutral-gpu-request-shared-connection.md).

## Context

One Worker pass talks to the cluster many times while it holds `campaigns.lock`. If one pass served two clusters, a cluster that does not answer would stop the other one.
A test of the real Worker code with simulated delays showed this. While one cluster did not answer, a submission to the other cluster waited 163 seconds in one shared pass and 2 seconds with separate passes.

## Decision

**Each cluster has a lane.** A lane has its own settings, Catalog, limits, `campaigns.lock`, Worker, Stagers, and archive threads. All lanes run in one controller process and use one campaign journal.

**A thread serves one cluster at a time.** `clusters.lane` sets the cluster of the thread. The settings, the Catalog, the locks, and the journal queries that find work follow it. No function passes the cluster on.

**The default cluster keeps its files.** Its settings and locks stay in the controller directory. Each other cluster has a directory below `clusters/`. A controller with one cluster reads and writes the same files as before.

**The journal needs no change.** The frozen `backend.ssh_host` of a campaign tells which lane runs it. The default lane also runs campaigns with an alias that is not configured any more, except when the frozen `manual_login` is true. Such a campaign is in no lane. No lane does its remote work, so it uses no slot and no GPU. It waits, and its status says so. It goes on when the cluster is configured again. The default lane still uploads its local results to Drive. Its asset pins, its name, its model class, and its bytes in its quota pool still count. A cancel ends at once only a task that was never submitted. A task with a Slurm job, or an uncertain submission without a job ID, stays `cancelling` until the cluster is configured again. The docstring of `campaign_store._mine` gives the rule for each kind of query.

**A model class belongs to one cluster.** The lock text of a class contains the name of a cluster that is not the default. An existing lock has no name and belongs to the default cluster.

**Lanes share one short lock.** `bundle_storage.lock` covers the publication of a bundle, from the first object that the journal does not know to the commit. Import, retirement, and the orphan sweep use it too. A lane takes it after its own lock and uses no network inside. An acceptance repeats its conflict checks under this lock, because another lane can accept during the slow checks.

**A closed manual login pauses its lane.** Each loop of the lane first asks the local `ssh` process if the login is open. If it is closed, the loop does nothing, so no attempt is used up. `manual_login` is now a setting of one cluster and replaces the list `manual_login_hosts`. A login can also close or expire during the work. When ssh or rsync loses its connection or does not end in time on a cluster with a manual login, the controller asks the local ssh process once if the login is open. If it is closed, fetch, staging, result staging, reclamation, observation, withdrawal, and cancel use no attempt and record no error or backoff. They stop for the rest of the pass and run again when the login opens. In the Drive upload, a remote call for a closed login or a campaign without a lane refuses at once. The upload goes on through the controller where it can. Else the record waits, and it does not count against the batch of the pass. A submission that meets a closed login stays uncertain, as after each other lost reply, and its hours stay debited until the attempt is withdrawn. A checkpoint copy, a probe, or a staging claim waits and can record an event. A campaign keeps `manual_login` in its frozen settings, so a removed cluster still gets no automatic login.

**The workspace path contains the name of the cluster.** Two clusters can share a file system. The controller refuses a storage path that is not in `<alias>-controller-workspace`, except for the default cluster.

## Checks

`tests/formal/campaign_worker/ClusterLanes.tla` models two lanes, one of which never has to answer. Each request of the other lane ends, one campaign name is accepted once, and one model class runs on one cluster. Three broken variants fail: one lock for all clusters, no second conflict check, and remote commands under the bundle lock.
Half of the generated walks run the real Worker in the lane of a second cluster.

## Rejected

- One controller process for each cluster behind a router. The model class locks, the result lists, and a later move of a campaign between clusters would need a protocol between the processes.
- One Worker that skips a cluster after a timeout. The first timeout in each pass still delays the other clusters.
- A cluster argument in each function. Most functions would only pass it on.
- A cluster column in the journal. It repeats `backend.ssh_host` and needs a migration.

## Consequences

- Each cluster adds 13 threads. Most of them wait.
- Capacity limits such as `max_active_gpus` apply to each cluster separately.
- New code that starts a thread must set its lane. Code that forgets it serves the default cluster.
- Managed storage, automatic scratch, and the Storage index still use commands of the first cluster, so another cluster refuses these settings.
