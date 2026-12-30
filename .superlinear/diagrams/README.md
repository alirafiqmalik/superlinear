# Architecture and workflow diagrams

Self-contained HTML + inline SVG diagrams generated with `/diagram-design` (`cathrynlavery/diagram-design`) using the custom **`superlinear`** profile (`#fafafa` paper, `#18181b` ink, `#6d28d9` violet focal accent, `#1d4ed8` blue network links — derived from [`docs/assets/icon.svg`](../../docs/assets/icon.svg)).

## Style selection (3-prototype comparison)

Three visual skins were prototyped side-by-side on the `system-architecture` topology before committing:

| Prototype | Accent / Link | Verdict |
|---|---|---|
| Editorial default | `#bf4520` tangerine / `#2e5aa8` blue | High contrast, but clashes with the repository's violet identity |
| Blueprint preset | `#1b4f9c` blue / `#1b4f9c` blue | Cohesive, but focal nodes blur into ordinary HTTP/SSH/Drive arrows |
| **Superlinear brand (selected)** | `#6d28d9` violet / `#1d4ed8` blue | Matches `icon.svg` violet accent while keeping focal durability/control paths distinct from network links |

## Inventory

| Folder | Diagram | Type | Covers |
|---|---|---|---|
| `architecture/` | [`system-architecture.html`](architecture/system-architecture.html) | Architecture | Clients, loopback HTTP/MCP API, Campaign Journal, Cluster Lanes, Slurm, Drive |
| `architecture/` | [`multi-cluster-lanes.html`](architecture/multi-cluster-lanes.html) | Architecture | Default vs. secondary Lane isolation, shared DB/locks/Drive, manual-login gate |
| `architecture/` | [`journal-and-index-schema.html`](architecture/journal-and-index-schema.html) | Database schema | `campaigns.db` column-level FKs, `storage-index.db`, and on-disk directories |
| `workflows/` | [`campaign-flow-sequence.html`](workflows/campaign-flow-sequence.html) | Sequence | Runner → API → Stager → Worker → Slurm/Archive with `ALT` lost-reply branch |
| `workflows/` | [`task-and-attempt-lifecycle.html`](workflows/task-and-attempt-lifecycle.html) | State machine | All 12 Task states, `.start` withdrawal, retryable refusals, Campaign roll-up |
| `workflows/` | [`worker-pass-and-locking.html`](workflows/worker-pass-and-locking.html) | Swimlane | L1/L2/L3 lock partial order across HTTP, Worker, Stagers, Archive, and Index |
| `subsystems/` | [`storage-assets-and-quotas.html`](subsystems/storage-assets-and-quotas.html) | Data flow | `bundle-objects/`, Home-first → PI fallback, Managed assets, scratch lease, index |
| `subsystems/` | [`result-archiving-and-drive.html`](subsystems/result-archiving-and-drive.html) | State machine + data flow | `result_archives` states, checkpoint recovery, Route B → A fallback, relay |
| `subsystems/` | [`telemetry-and-usage-pipeline.html`](subsystems/telemetry-and-usage-pipeline.html) | Data flow | tmux collector → `sync-telemetry.sh` → `summaries.db` → retention → consumers |

## Validate

```sh
for f in .superlinear/diagrams/*/*.html; do
  python3 ~/.agents/skills/diagram-design/scripts/self_check.py "$f"
  python3 ~/.agents/skills/diagram-design/scripts/verify_geometry.py "$f"
done
```

Open any `.html` file directly in a browser. No build step or external images are required.
