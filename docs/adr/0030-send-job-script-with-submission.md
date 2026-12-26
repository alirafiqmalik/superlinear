# Send the job script with the submission

Accepted on 2026-12-26. Amends [ADR 0009](0009-headless-campaign-controller.md) and [ADR 0021](0021-uploads-outside-the-worker-pass.md).

The Worker formerly sent a job script in a separate remote command under `campaigns.lock`. A second command took the receipt lock and called `sbatch`.

One remote command now takes the receipt lock, reads the script from standard input, and verifies its length. It publishes the script by rename, then calls `sbatch`. A short write leaves the previous file intact and returns proof that `sbatch` did not run.

A confirmed SSH connection or DNS failure before the remote command starts lets the controller retry. A multiplexed session error leaves the outcome uncertain even if SSH then fails to connect again. A dropped connection without a reply can happen on either side of `sbatch`. The attempt stays uncertain. The Worker can recover it from a receipt or a Slurm observation. The start marker still fences withdrawals.

Preparing the script in a separate command outside the campaign lock would still require two remote calls and a check that the script belongs to the current intent.
