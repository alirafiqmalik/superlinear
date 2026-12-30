# Reuse verification of unchanged scratch assets

Accepted on 2026-12-23.
[ADR 0021](0021-uploads-outside-the-worker-pass.md) moves staging and stamp checks from the Worker to Stagers.

This amends [ADR 0016](0016-pinned-assets-and-retryable-refusals.md) for controller-host files staged on scratch. [Persistent Unity assets](0017-persistent-unity-assets.md) keep their checks inside each allocation.

## Decision

After a full SHA-256 check, the controller saves the verified file's metadata under `$UNITY_HPC_DATA/controller/asset-verifications/`, keyed by SSH host, scratch root and pinned digest. A Unity stamp alone can establish quota credit at acceptance. Anyone who can rewrite the file under the same Unity account could also replace that stamp, so staging requires independent evidence from the controller.

The Worker checks known digests together in one remote command. Under each digest lock it checks directory ownership, file type, permissions, link count and pinned size. The device, inode, size, modification and change times in nanoseconds, and mode must agree across the current file, Unity stamp and local record. A match skips the file read. A missing or changed record sends just that digest through full verification. A digest mismatch stops staging. Replacing an evicted file that received quota credit still requires a capacity check.

## Consequences

The first use after upgrade checks existing scratch files in full. Losing the local records has the same effect. Reuse assumes that the filesystem reports changes to file identity or metadata. Silent corruption with unchanged metadata can go undetected. Reuse adds no work inside the allocation and does not change campaign identity, source publication or submission.
