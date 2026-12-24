<h1><img src="docs/assets/icon.svg" alt="" width="48" height="48" align="absmiddle">&nbsp;&nbsp;superlinear</h1>

**Portable experiment bundles. Exact hardware classes. Durable results.**

A headless Python controller for research campaigns on **Unity Slurm**.
Your project declares commands, resources, dependencies, and required files.
The controller preserves source identity, places tasks, reconciles attempts,
and retrieves results—even after the submitting client exits.

[![Tests](https://github.com/alirafiqmalik/superlinear/actions/workflows/test.yml/badge.svg)](https://github.com/alirafiqmalik/superlinear/actions/workflows/test.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[Quickstart](#quickstart) · [Documentation](docs/README.md) · [Architecture](ARCHITECTURE.md) · [Contributing](CONTRIBUTING.md)

![Architecture: a project runner sends a bundle declaration through CLI or MCP HTTP clients to the local controller. Its planner, SQLite journal, and worker coordinate Unity Slurm tasks and retrieve declared outputs.](docs/assets/campaign-flow.svg)

## What the controller guarantees

| Capability | Behavior | Implementation |
|---|---|---|
| Frozen source | Snapshot the experiment bundle before execution; identical declarations reuse campaign identity. | [Declaration and bundle contract](controller/campaign_contract.py) |
| Hardware consistency | Persist a model class's GPU fingerprint and check assigned device evidence before accepting results. | [Hardware class](controller/hardware_class.py), [in-job attestation](controller/attestation.py), [hardware journal](controller/campaign_store.py) |
| Recoverable attempts | Persist submission intent before SSH; reconcile uncertain outcomes before another submission. | [Campaign worker](controller/campaigns.py) |
| Bounded recovery | Retry declared infrastructure failures within a durable budget; transfer retries do not repeat compute. | [Campaign lifecycle](controller/campaign_lifecycle.py) |
| Incremental results | Require declared output files and expose durable result-event cursors. | [HTTP interface](controller/http.py), [result journal](controller/campaign_store.py) |
| Evidence-aware placement | Filter hardware and policy first, then rank compatible partitions using measured wait history. | [Planner](controller/campaign_planner.py) |

The project owns scientific methods and result interpretation. The controller
checks declared files and hardware evidence; Slurm owns allocation and start
times. Application failures require a new campaign. See the
[current contract](docs/adr/0009-headless-campaign-controller.md).

## Quickstart

You need access to Unity, Python (CI uses **3.12**), OpenSSH, and rsync.
The controller uses Python's standard library, and it serves the agent tools
itself at `http://127.0.0.1:8300/mcp`.

### 1. Start the controller

```bash
git clone https://github.com/alirafiqmalik/superlinear.git
cd superlinear
scripts/hpc-controller --fg --no-tailscale
```

Keep that terminal open. The HTTP API listens on `127.0.0.1:8300` by default.
For persistent operation, follow the [user-service guide](docs/backend-campaigns.md#keep-the-service-running).

### 2. Configure cluster access

In a second terminal at the repository root, create a local `backend.json` with
your account's values. This filename is gitignored.

```json
{
  "account": "pi_yourlab_umass_edu",
  "ssh_host": "unity",
  "ssh_identity": "~/.ssh/unity_cluster_ed25519",
  "remote_root": "/work/pi_yourlab_umass_edu/<user>/unity-controller",
  "cpu_partitions": ["cpu", "cpu-preempt"],
  "allowed_partitions": ["gpu", "gpu-preempt"],
  "max_active_tasks": 4,
  "max_active_gpus": 1
}
```

```bash
scripts/hpc-campaign configure backend.json
scripts/hpc-campaign probe
```

Use the [SSH access guide](docs/guides/ssh-access.md) to establish noninteractive
access first. A missing or stale catalog blocks new submissions.

### 3. Plan, submit, and collect

The included [CPU example](examples/cpu-result/) writes a small JSON result.
Its declaration uses the same contract as a project's runner:

```json
{
  "schema_version": 1,
  "campaign_id": "cpu-result-example",
  "bundle": {"path": "examples/cpu-result"},
  "max_concurrent": 1,
  "max_attempts": 2,
  "tasks": [{
    "task_id": "summarize",
    "argv": ["python3", "task.py"],
    "resources": {
      "gpu_count": 0, "cpus": 1,
      "memory_mb": 1024, "walltime_seconds": 300
    },
    "outputs": ["result.json"]
  }]
}
```

```bash
scripts/hpc-campaign plan examples/cpu-result/campaign.json
scripts/hpc-campaign submit examples/cpu-result/campaign.json
scripts/hpc-campaign watch cpu-result-example
scripts/hpc-campaign results cpu-result-example
```

Planning is read-only. Submission permits cluster work. The bundle path must
exist on the **controller machine**; this example assumes the controller started
at the repository root. For a remote controller, use a source path on that
machine and select its address with `UNITY_CONTROLLER` or `--url`.

Plan, submit, status by ID, and cancel report the bundle digest, byte size, and
exclusions. For the full source file inventory, add `?include_files=true` to
the HTTP plan or campaign detail request.

Results include events and artifact identities. Save `next_cursor` and pass it
to `results --after` to resume. See [the HTTP and artifact contract](docs/backend-campaigns.md)
for retrieving files and declaring GPU tasks or dependencies.

## How a campaign moves through the system

```mermaid
sequenceDiagram
    participant R as Project runner / client
    participant C as HTTP controller
    participant J as SQLite journal
    participant S as Unity Slurm
    R->>C: Plan bundle + task declaration
    C-->>R: Hardware fit, policy, catalog age
    R->>C: Submit declaration
    C->>J: Freeze source identity and task state
    C->>J: Record attempt intent
    C->>S: Stage source and submit over SSH
    S-->>C: Receipt / scheduler observations
    Note over C,S: Reconcile uncertain attempts before resubmitting
    S->>S: Attest device, execute command, write outputs
    C->>S: Retrieve declared files and diagnostics
    C->>J: Verify evidence and append result events
    R->>C: Read results after saved cursor
    C-->>R: Events, artifacts, next_cursor
```

State lives outside the installation under `$UNITY_HPC_DATA`: a campaign journal,
immutable bundles, retrieved artifacts, and a separate telemetry archive.
See [architecture](ARCHITECTURE.md) for stores and recovery boundaries.

## CLI and agent clients

| Interface | Entry point | Role |
|---|---|---|
| Service | [`scripts/hpc-controller`](scripts/hpc-controller) | Run the persistent controller |
| CLI | [`scripts/hpc-campaign`](scripts/hpc-campaign) | Configure, plan, submit, watch, retrieve events, cancel |
| CLI | [`scripts/hpc-storage`](scripts/hpc-storage) | Quota, owned storage by item and class, growth, and cleanup of unused snapshots |
| MCP | `http://127.0.0.1:8300/mcp`, served by [the controller](controller/mcp_tools.py) | The same HTTP operations for every agent, from one server |
| Skills | [`connect`](skills/connect/SKILL.md), [`dispatch`](skills/dispatch/SKILL.md), [`doctor`](skills/doctor/SKILL.md), [`get-feedback`](skills/get-feedback/SKILL.md) | Prepare campaigns, manage their lifecycle, diagnose the backend, tune project resource requests |

The plugin is distributed through the
[PhD Agentic Tools marketplace](https://github.com/alirafiqmalik/phd-agentic-tool).
Its install ID remains **`unity-hpc@phd-agentic-tools`** for Claude Code and Codex.
After registering that marketplace, install with the client you use:

```text
# Claude Code
/plugin install unity-hpc@phd-agentic-tools
```

```bash
# Codex
codex plugin add unity-hpc@phd-agentic-tools
```

The repository name is `superlinear`; existing skill and MCP names stay
`unity-hpc`. The plugin starts no process: both clients connect to the
controller's MCP endpoint, so every agent session shares one server and sees the
tools of the running controller. A client without the plugin can add the URL
directly, for example `codex mcp add unity-hpc --url http://127.0.0.1:8300/mcp`.
See [ADR 0015](docs/adr/0015-one-mcp-endpoint-in-the-controller.md).

If a host gives its agents MCP servers from its own registry (for example a T3
Code entry named `unity-hpc`), also add the server to Claude's user config with
the same name:

```bash
claude mcp add --scope user --transport http unity-hpc http://127.0.0.1:8300/mcp
```

Claude then skips the plugin's copy, so each tool shows one time. Codex merges
servers that have the same name and needs no extra step.

## Storage

[Managed campaign storage](docs/managed-campaign-storage.md) runs active tasks on allocated scratch, stages results under the first eligible personal or PI root, and verifies a Google Drive archive. It requires separate scratch and retained byte estimates. The default configuration leaves this mode off.

The controller keeps a Storage index of the owned roots: a daily parallel scan
on the login node, a quota reading every 30 minutes, and the history in
`storage-index.db`. `scripts/hpc-storage` (or the `unity_storage` tool) shows quota
use, owned bytes against other users, size and growth by item and class, and
removable controller snapshots. Configure it with the `storage_index` backend
setting; see [backend operations](docs/backend-campaigns.md#storage-index) and
[ADR 0014](docs/adr/0014-storage-index-and-lifetimes.md).

## Telemetry with explicit limits

Bounded collection retains node and queue snapshots, accounting records, and
job-step resource peaks. The planner uses available evidence with sample counts
and uncertainty. Allocation counts and peaks are **not time-weighted utilization**.
Unknown history and measurements remain unknown.

The [capability assessment](docs/research/unity-backend-capabilities.md) records
what Unity exposed, when it was observed, and what those observations cannot
establish. The [backend guide](docs/backend-campaigns.md#collect-historical-telemetry)
explains scheduled collection and retention.

## Repository map

```text
controller/       Campaign contract, planner, journal, worker, storage index, HTTP and MCP service
cluster-intel/    Bounded collection, parsing, rollup, archive migration
lib/              Shared paths, configuration, Telemetry archive, retention
scripts/          Stable service and operator commands
skills/           connect / dispatch / doctor / get-feedback
examples/         Executable campaign declarations and portable tasks
docs/
  guides/         Setup and component ownership
  research/       Dated evidence and measurement limits
  adr/            Architecture decisions
  agents/         Contributor-agent conventions
  assets/         Editable architecture diagram and SVG
tests/            Contract, recovery, transport, telemetry, shipping guards
```

Start at the [documentation index](docs/README.md) or
[controller module map](controller/README.md). Runtime and plugin entry points
stay at stable paths for installed clients and deployed services.

## Development

```bash
python -m pip install pytest
python -m pytest -q
scripts/release-check
```

Tests exercise recovery, uncertain submissions, hardware locks, artifact
retrieval, placement policy, telemetry, and shipping guards with local fixtures.
See [Contributing](CONTRIBUTING.md) for environment setup and change conventions.
Report reproducible problems in
[GitHub Issues](https://github.com/alirafiqmalik/superlinear/issues).

Licensed under [MIT](LICENSE).
