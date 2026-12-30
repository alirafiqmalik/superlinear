# Keep pinned campaign assets across scratch leases

Accepted on 2026-12-21.
[ADR 0019](0019-home-first-assets-and-idle-retirement.md) replaces the PI-only placement and adds the end of an asset's life.
[ADR 0021](0021-uploads-outside-the-worker-pass.md) moves staging and stamp checks from the Worker to Stagers.

This amends the source rule in [ADR 0016](0016-pinned-assets-and-retryable-refusals.md). The project still supplies the name and SHA-256. A pin can now identify a read-only file in the operator's persistent Unity storage. The local path remains available for existing installations.

## Decision

Use one file per digest under the eligible managed PI root. An explicit import verifies the source and publishes the file with the same ownership checks, digest lock and atomic rename as scratch publication. A private Drive backup can restore a missing file by project, file ID, size and SHA-256. The controller streams recovery through a pipe. It never sends the Drive credentials to a task.

Planning stays offline. Acceptance checks the verification stamp before requesting scratch, and freezes the Unity root with the pin. If a backup is needed, the controller releases the campaign lock before recovery and repeats acceptance checks afterwards. A failed recovery leaves no campaign or reservation. A changed file blocks execution.

The Worker rechecks the stamp before submission. The compute node hashes the pins before each attempt, including jobs that waited in Slurm. This costs allocation time but keeps the transfer and full hash outside the campaign lock. Tasks read the same file through the existing environment and container bindings. There is no copy on scratch to charge or reclaim.

## Consequences

Scratch can expire between campaigns without invalidating the inputs. The PI location must be readable on compute nodes. Its quota and lifetime now cover these shared files. Automatic scratch release, result reclamation and source reclamation cannot retire them.

A longer scratch lease would postpone the next upload. A second cache on scratch would spend capacity and copy time on every fresh lease. Direct bindings avoid both costs. The operator can migrate selected pins independently, keep their original files for rollback and verify new campaigns before retiring those files. See the [operator procedure](../../../docs/reference/managed-campaign-storage.md#keep-inputs-on-unity).
