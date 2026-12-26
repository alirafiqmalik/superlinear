# Fit jobs to the remaining hours

Accepted on 2026-12-25. Amends [ADR 0009](0009-headless-campaign-controller.md).

## Context

Some clusters give an account a number of hours. Slurm starts a job there only if the whole time limit of the job fits into the remaining hours. A job that does not fit waits in the Slurm queue without a message to the agent.
Most jobs end long before their time limit. On 1,601 past tasks, a limit of 1.5 times the longest earlier run released 21% of the reserved hours, and 0.5% of the tasks would have reached it.
Jobs must start as early as possible. A refusal at submission would stop work that can run later.

## Decision

The Worker checks each task at admission, after the other limits.

1. **As declared.** The job goes to each eligible partition where its declared time limit fits.
2. **With a shorter limit.** If no partition fits, the limit becomes 1.5 times the longest completed run of the same model class on this cluster, and at least 15 minutes. This needs five earlier runs.
3. **Later.** If that does not fit, only this task waits. Its `error` shows the missing hours and the time limits that fit now. Each pass checks it again, so it starts without a new request. If the campaign is cancelled, the `error` says that the task waited for hours.

**A shorter limit never loses work.** A job that reaches it goes back to `waiting`, and its next attempt has the declared limit. This attempt does not depend on `max_attempts`. A `TIMEOUT` at a limit that Slurm or an administrator sets is a usual `TIMEOUT` and uses up an attempt.

**The submission intent records the granted limit.** It keeps the time limit and the partitions of the job as `granted` in the `receipt` of the attempt. The journal schema does not change, so older versions can still read it. The declaration keeps its time limit. An attempt from before version 0.38.1 has no record: it costs its declared limit in the most expensive allowed partition, and a `TIMEOUT` before its declared limit counts as a shorter limit.

**The free hours are an estimate.** They are the hours that Slurm reported in the last survey, minus the cost of the tasks that wait in Slurm or started after the survey. The cost uses the granted limit in the granted partitions. A job started after the survey if the time of its observation minus its elapsed seconds is later than the survey. squeue gives no start time, and sacct gives the time of the cluster without a zone, so the Worker does not compare those times. Slurm still enforces the real limit.

## Rejected

- A refusal at submission. The hours can become free when running jobs end.
- A shorter limit for each job. It would cause more second attempts, also when enough hours remain.
- No check in the controller. Slurm holds the job, but the agent does not see the missing hours or the cheaper options.

## Consequences

- A cluster without a limit does not use this rule.
- The estimate can hold a task for one survey interval longer than necessary, at most 15 minutes.
