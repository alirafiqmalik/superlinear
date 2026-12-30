# Send the results of each cluster to Drive through the controller

Accepted on 2026-12-25. Amends [ADR 0023](0023-one-lane-for-each-cluster.md).

## Context

The results of all clusters must be in one Google Drive with one layout.
The first plan was a copy of the Google credential on each cluster. A shared cluster has many users and administrators, and a copy there is one more secret to protect and revoke.
The default cluster already sends its results through the controller: the controller has the only credential. On another cluster, the Worker already collects and verifies the declared outputs on the controller.

## Decision

**The controller sends the results.** A cluster without managed storage uses the Drive of the default cluster, if the controller has its own `rclone` remote for it. The same archive thread and the same layout serve all clusters. No cluster gets a credential.

**The upload is in the journal before the task completes.** The Worker adds the archive record with the verified receipts first. A restart between the two steps repeats the collection and loses no upload.

**The upload reads the collected files.** It makes no second copy. The files stay on the controller, and downloads use them.

**The manifest names the cluster.** The receipt of each file and `manifest.json` contain `cluster`. Manifests of the default cluster do not change.

**A closed login does not stop an upload.** The files are already on the controller, so this loop of the lane continues.

## Rejected

- A copy of the credential on each cluster. It is useful only if the connection of the controller becomes the limit for large results. Until then it adds risk and no speed for the jobs, because an upload starts after the job ends.
- A Drive setting for each cluster. One project would then have its results in several places.

## Consequences

- Each result crosses the connection of the controller two times.
- The controller needs disk space for the results of these clusters.
- Checkpoints and the outputs of earlier attempts of these clusters do not go to Drive.
