# Reconcile ended jobs after a lost submission reply

Accepted on 2026-12-26. Extends [ADR 0009](0009-headless-campaign-controller.md).

Slurm can accept and finish a job before `sbatch` reports a communication error. An empty queue cannot distinguish that outcome from a refusal.

A communication error leaves the attempt `uncertain`. A known transient refusal returns it to `waiting`. For other errors, the submission shell checks the queue and tries to set the withdrawal marker under the receipt lock. If the shell wins, the attempt ends as `rejected`. If the job already started, the attempt stays `uncertain`. The Worker uses its existing batched queue and accounting query to find the job by its unique name and collect the result. The start marker keeps the attempt fenced while accounting catches up.

An operator may close one uncertain attempt. The controller checks both Slurm sources under the receipt lock. It uses the same withdrawal marker as the Worker. A receipt, existing work, or a failed check prevents closure. The journal records the supplied operator name and reason with the withdrawal.

An accounting query during submission would lengthen the locked part of the pass. The batched Worker query already provides the terminal state and exit code that result collection needs.
