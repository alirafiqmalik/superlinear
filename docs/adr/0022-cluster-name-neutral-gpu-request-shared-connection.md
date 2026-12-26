# Name the cluster, state the GPU need, and share one SSH connection

Accepted on 2026-12-25. [ADR 0023](0023-one-lane-for-each-cluster.md) replaces the list `manual_login_hosts` with one setting for each cluster. Amends [ADR 0009](0009-headless-campaign-controller.md), [ADR 0011](0011-controller-module-ownership.md), and [ADR 0020](0020-gpu-options-and-work-pools.md).

## Context

The controller will use more than one Slurm cluster. Three facts stood in the way.

- The controller stored an unknown `cluster` in a declaration and ignored it, so the campaign ran on the wrong cluster.
- Each GPU request named hardware of one cluster, so no other cluster could run it.
- Each command opened a new SSH connection, about 1.1 seconds each. Some clusters also need a password and a second factor at each login, so the controller cannot open connections there.

## Decision

**The SSH alias is the name of the cluster.** A declaration can name it in `cluster`. The plan and the acceptance refuse a name that is not configured. The controller adds no default to the declaration, because a new key changes the request identity and breaks each resend.

**A neutral request states the need.** `gpu_count` and `min_gpu_memory_mb` replace every field that names hardware. One function, `fit_to_cluster`, converts the request into `gpu_options` for the plan and for the acceptance. It runs after the request identity is computed. The task keeps the request beside the result, so a different cluster can convert it again.

**The Model class locks the request.** The fingerprint contains `min_gpu_memory_mb` and not the models. With the models in it, the same class would conflict on each cluster, and after each change of the model list.

**The model list holds only attested hardware.** The shipped list has the x86 models of Unity whose name and memory finished jobs reported. An operator can replace it with `gpu_models`.

**One connection for the Slurm protocol.** OpenSSH connection sharing carries all campaign commands and transfers. `ssh` itself falls back to a separate connection when the cluster refuses another session. A service stop kills the shared connection with the process group of the unit.

**A manual login is a limit in Cluster access.** For the aliases in `manual_login_hosts`, every command that the controller runs can use only an open login. `ssh` runs a `ProxyCommand` that prints what to do in place of a connection. No caller has to know the rule. The setting is live, because it describes the cluster and not the campaign.

## Measurements

Measured on 2026-12-25 from one controller host.

| Case | Result |
|---|---|
| Unity command, separate connection | 1,049 ms |
| Unity command, shared connection | 78 to 119 ms |
| Small command during three uploads | median 463 to 1,195 ms shared, 1,119 to 1,276 ms separate |
| Eleventh session while ten are open | 1,107 to 1,189 ms, through a separate connection |
| Closed manual login | fails in less than 130 ms and starts no connection |

## Rejected

- A permanent remote shell. It needs about 31 ms for each command, but it adds a protocol and hidden state on both sides.
- A default `cluster` in each declaration. It changes the identity of 2,579 recorded campaigns.
- A minimum memory as a Slurm feature such as `vram40`. The feature exists only on Unity, and the attestation still needs the exact device names.
- A login mode that each campaign freezes. An open campaign would continue to start logins after the operator marks the cluster as manual.

## Consequences

- A neutral request can get a slow or an expensive GPU. A later change must select by cost on clusters with an allocation.
- All commands in progress fail together when the shared connection breaks. The recovery is the same as for one broken connection.
- The shared connection keeps the group membership of its login until the service restarts.
