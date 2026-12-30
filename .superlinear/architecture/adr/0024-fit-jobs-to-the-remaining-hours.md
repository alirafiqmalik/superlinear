# Fit jobs to the remaining hours

Accepted on 2026-12-25. Amends [ADR 0009](0009-headless-campaign-controller.md).

## Context

Some clusters give an account a number of hours. Slurm starts a job there only if the whole time limit of the job fits into the remaining hours. A job that does not fit waits in the Slurm queue without a message to the agent.
Most jobs end long before their time limit. On 1,601 past tasks, a limit of 1.5 times the longest earlier run released 21% of the reserved hours, and 0.5% of the tasks would have reached it.
Jobs must start as early as possible. A refusal at submission would stop work that can run later.

## Decision

The Worker checks each task at admission, after the other limits.

1. **As declared.** The job goes to each eligible partition where its declared time limit fits.
2. **With a shorter limit.** If no partition fits, the limit becomes 1.5 times the longest completed run of the same model class on this cluster, and at least 15 minutes. It is whole minutes, rounded down. This needs five earlier runs.
3. **Later.** If that does not fit, only this task waits. Its `error` shows the missing hours and the time limits that fit now. Each pass checks it again, so it starts without a new request. If the campaign is cancelled, the `error` says that the task waited for hours.

**A shorter limit never loses work.** A job that reaches it goes back to `waiting`, and its next attempt has the declared limit. The first attempt that ends with `TIMEOUT` at a shorter limit that the controller granted is `shortened`. That attempt uses nothing of `max_attempts`, and the task then gets only its declared limit. A withdrawn or refused intent does not count. Only a `TIMEOUT` at or after the granted limit counts, because Slurm ends a job at a limit of whole minutes only at or after the limit. A `TIMEOUT` at a lower limit that Slurm or an administrator sets is a usual `TIMEOUT` and uses up an attempt.

**The submission intent records the granted limit.** It keeps the time limit and the partitions of the job as `granted` in the `receipt` of the attempt. The journal schema does not change, so older versions can still read it. The declaration keeps its time limit. An attempt from before version 0.38.1 has no record: it costs its declared limit in the most expensive allowed partition, and each `TIMEOUT` before its declared limit counts as a shorter limit, without a bound on the number of such retries. Make sure that no job of an older version with a shorter limit is open before an upgrade.

**The free hours are an estimate.** They are the hours that Slurm reported in the last survey, minus the cost of each attempt that the survey can leave out. An attempt counts from its intent until a survey that started after the controller first saw the job run or end. The observation keeps that first time as `seen_at`, in controller UTC. A job that is pending again has no `seen_at`. The Catalog keeps the time before the remote read as `survey_started_at`. `observed_at` keeps its meaning, the time after the read. An older Catalog has no `survey_started_at`, and the estimate then uses `observed_at`. The estimate trusts the controller clock: if it goes back, a job can count for one survey too few. Slurm rounds a time limit up to whole minutes, so each cost uses whole minutes, rounded up, and `granted` keeps the minutes that Slurm gives. The estimate uses the free hours without rounding. A job in Slurm costs its granted limit in the most expensive of its partitions, and an ended job costs its elapsed time. squeue gives a start time (`%S`), but the adapter keeps it only as an estimate for pending jobs, and sacct gives the time of the cluster without a zone, so the Worker does not use those times. The hours of a job count as used from its intent. They come back only when Slurm proves that it made no job: a full limit, or a refusal. Slurm still enforces the real limit.

## Rejected

- A refusal at submission. The hours can become free when running jobs end.
- A shorter limit for each job. It would cause more second attempts, also when enough hours remain.
- No check in the controller. Slurm holds the job, but the agent does not see the missing hours or the cheaper options.

## Consequences

- A cluster without a limit does not use this rule.
- The estimate can hold a task longer than necessary: until the next survey after Slurm reports the change, and then until the next Worker pass. So the delay depends on the survey interval and on `poll_seconds`. A refresh of the survey can end it sooner.
- If Slurm requeues a job and starts it again between two Worker passes, the controller does not see the pending state, and the job keeps its first `seen_at`. The estimate can then count that job for one survey too few. We accept this limit.
