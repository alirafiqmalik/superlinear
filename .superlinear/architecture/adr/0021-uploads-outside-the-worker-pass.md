# Upload campaigns in their own threads, and ask Slurm before the campaign lock

Accepted on 2026-12-23. Amends [ADR 0011](0011-controller-module-ownership.md), [ADR 0017](0017-persistent-unity-assets.md), and [ADR 0018](0018-scratch-asset-verification.md).

## Context

The Worker did every step of every campaign in one pass, under one lock. An upload was one of those steps. One upload of 15.6 GB held the lock for 26 minutes: no campaign could be accepted or cancelled, no other campaign could submit, and no finished result was collected. In the live journal, 2,294 uploads took 17 seconds at the median, but the median time from acceptance to the end of the upload was 113 seconds. The rest was waiting: one upload at a time, newest campaign first, and up to one poll between two steps. Each pass also asked Slurm about each campaign in turn, about 1.3 seconds each, with up to 114 campaigns open.

## Decision

**Stagers.** `controller/staging.py` uploads sources and assets in its own threads. `max_concurrent_stagings` (default 3, at most 8) sets how many run at once. The Worker submits only staged campaigns. Its submission command receives the job script on standard input. See [ADR 0030](0030-send-job-script-with-submission.md). A Stager uploads a campaign before there is capacity for its tasks, so the tasks can start as soon as there is.

**The staging claim is the only shared state.** It is a journal row, written in the transaction that checks that the campaign is open. While it exists, the campaign's storage stays counted, its snapshot stays pinned, and its scratch root is not released, whatever the campaign state. `record_staged` ends the claim and marks the campaign staged in one transaction, and only when no cancel came first. After a failure or a crash the claim ends only when the local process groups ended and each remote lock file of the upload is free. Until then the claim is abandoned: it has no slot, and any Stager can end it. Each remote command that uploads data takes its lock before any slow check, so the lock file shows it.

**Slots.** Each Stager holds a lock file for its slot. The lock bounds the uploads across controller processes, and it shows whether the owner of a claim lives: the next holder of a slot abandons the claims that a crash left there.

**One queue rule: first ready, first served.** A campaign becomes ready when it is accepted, or when the backoff after its last failed upload ends. The backoff doubles from `retry_backoff_seconds` to at most ten minutes. No campaign can wait without limit, so no separate share for retries is needed. Admission takes the oldest campaign first.

**One Slurm query for all campaigns, before the lock.** The pass uses an answer only when the task record is still the one that the query was for. The next pass asks again about any other task. When a query fails, halves of it find the attempts that cause the failure, so they do not hold back the others. The jobs of a cancelled campaign end with one `scancel`.

**Signals.** Acceptance wakes a Stager, and the end of an upload wakes the Worker. The poll remains as a fallback.

## Rejected

- Give the lock up during the upload inside the pass. This keeps acceptance and cancel fast, but the pass still waits for the upload, and every value read before the upload must be read again after it.
- A counter that gives retries a share of the uploads. The time at which a campaign became ready gives the same guarantee.
- End a claim after a time limit. A lost connection must not release storage that a remote process still fills.

## Consequences

- When a campaign's cluster access stops working for good, its claim cannot end: nothing proves that its writers stopped. Its storage stays reserved until the access works again.
- A campaign that cannot be placed now is still uploaded. Its scratch space was already reserved at acceptance.
- A submission, a `scancel`, and the retrieval of an unmanaged campaign still run under the campaign lock. Each call has its own time limit. Managed campaigns retrieve results in the archive threads.
- A pass that holds the lock for more than a minute writes a `campaign-pass-slow` event.
- `tests/formal/campaign_worker` models the uploads, and its walks run a pass or a cancel in the middle of one.
