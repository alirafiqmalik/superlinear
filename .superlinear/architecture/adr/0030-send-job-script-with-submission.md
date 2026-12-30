# Send the job script with the submission

Accepted on 2026-12-26. Amends [ADR 0009](0009-headless-campaign-controller.md) and [ADR 0021](0021-uploads-outside-the-worker-pass.md).

The Worker formerly sent a job script in a separate remote command under `campaigns.lock`. A second command took the receipt lock and called `sbatch`.

One remote command now takes the receipt lock, reads the script from standard input, and verifies its length. It publishes the script by rename, then calls `sbatch`. A short write leaves the previous file intact and returns proof that `sbatch` did not run.

An SSH exit of 255 with empty stdout lets the controller retry at the normal interval when stderr shows only DNS failure, one or more TCP connection failures, or a failure identified as occurring during the SSH banner exchange. OpenSSH exchanges the banner before authentication. Bare close, reset, and timeout diagnostics can also come from packet handling after login, so they leave the attempt uncertain. A multiplexed session error leaves the outcome uncertain even if SSH then fails to connect again. The Worker can recover an uncertain attempt from a receipt or a Slurm observation. The start marker still fences withdrawals.

Preparing the script in a separate command outside the campaign lock would still require two remote calls and a check that the script belongs to the current intent.
