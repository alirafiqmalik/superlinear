# superlinear internal documentation index

Single lookup index for agent-facing rules, internal architecture, ADRs, workflows, and architecture diagrams.

- **End-user docs:** [`../docs/README.md`](../docs/README.md) (quickstart, guides, reference contracts, research, figures)
- **Verification & tests:** [`../.tests/INDEX.md`](../.tests/INDEX.md) (`.tests/run.sh`, unit/integration suite, live journeys, TLC formal checks)
- **Setup & config files** remain outside `.superlinear/` (`.claude-plugin/`, `.codex-plugin/`, `.github/`, `scripts/`, `skills/`, `.claude/skills/`, `AGENTS.md`, `README.md`, `CONTRIBUTING.md`). Root `AGENTS.md` stays at the repository root for coding-agent harness auto-discovery.

## Directory layout

```text
.superlinear/
├── INDEX.md                              # This master lookup index
├── agents/                               # Contributor-agent rules, glossary & tracker conventions
│   ├── CONTEXT.md                        # Canonical glossary & retired terms
│   ├── domain.md                         # Canonical domain-doc consumption & ADR rules
│   ├── issue-tracker.md                  # Canonical GitHub Issues & blocking-edge conventions
│   └── triage-labels.md                  # Canonical triage label vocabulary
├── architecture/                         # Internal architecture, module map & ADRs
│   ├── ARCHITECTURE.md                   # Canonical internal architecture
│   ├── controller-modules.md             # Mirror of controller/README.md
│   └── adr/                              # Canonical Architecture Decision Records (0003–0031)
├── workflows/                            # Human-reviewable Markdown mirrors of skill workflows
│   ├── verification/                     # Mirrors of .claude/skills/verify-*/
│   │   ├── verify-campaign-worker.md
│   │   ├── verify-campaign-storage.md
│   │   └── storage-operations/
│   │       ├── overview.md
│   │       ├── README.md
│   │       ├── bundle-reuse.md
│   │       ├── campaign-status.md
│   │       └── legacy-retirement.md
│   └── plugin-skills/                    # Mirrors of shipped skills/*/SKILL.md
│       ├── allocations.md
│       ├── connect.md
│       ├── dispatch.md
│       ├── doctor.md
│       └── get-feedback.md
└── diagrams/                             # Self-contained HTML+SVG diagrams (/diagram-design)
    ├── README.md
    ├── architecture/
    │   ├── system-architecture.html
    │   ├── multi-cluster-lanes.html
    │   └── journal-and-index-schema.html
    ├── workflows/
    │   ├── campaign-flow-sequence.html
    │   ├── task-and-attempt-lifecycle.html
    │   └── worker-pass-and-locking.html
    └── subsystems/
        ├── storage-assets-and-quotas.html
        ├── result-archiving-and-drive.html
        └── telemetry-and-usage-pipeline.html
```

## Fast lookup

| Need to understand… | Read | Diagram |
|---|---|---|
| Terminology & retired words | [`agents/CONTEXT.md`](agents/CONTEXT.md) | — |
| Non-negotiable controller rules | [`AGENTS.md`](../AGENTS.md) | [`worker-pass-and-locking.html`](diagrams/workflows/worker-pass-and-locking.html) |
| Overall system ownership & components | [`architecture/ARCHITECTURE.md`](architecture/ARCHITECTURE.md) | [`system-architecture.html`](diagrams/architecture/system-architecture.html) |
| Which Python module owns a behavior | [`architecture/controller-modules.md`](architecture/controller-modules.md) | — |
| Multi-cluster Lanes & manual logins | [ADR 0023](architecture/adr/0023-one-lane-for-each-cluster.md), [ADR 0026](architecture/adr/0026-managed-storage-on-each-cluster.md) | [`multi-cluster-lanes.html`](diagrams/architecture/multi-cluster-lanes.html) |
| SQLite tables, FKs & on-disk paths | [`architecture/ARCHITECTURE.md`](architecture/ARCHITECTURE.md#data) | [`journal-and-index-schema.html`](diagrams/architecture/journal-and-index-schema.html) |
| End-to-end submission & result flow | [`architecture/ARCHITECTURE.md`](architecture/ARCHITECTURE.md#execution-flow) | [`campaign-flow-sequence.html`](diagrams/workflows/campaign-flow-sequence.html) |
| Task states, `.start` withdrawal & retries | [ADR 0009](architecture/adr/0009-headless-campaign-controller.md), [ADR 0029](architecture/adr/0029-reconcile-ended-jobs-after-a-lost-reply.md), [ADR 0030](architecture/adr/0030-send-job-script-with-submission.md) | [`task-and-attempt-lifecycle.html`](diagrams/workflows/task-and-attempt-lifecycle.html) |
| Bundles, assets, quotas & scratch leases | [ADR 0013](architecture/adr/0013-content-addressed-campaign-storage.md), [ADR 0014](architecture/adr/0014-storage-index-and-lifetimes.md), [ADR 0019](architecture/adr/0019-home-first-assets-and-idle-retirement.md) | [`storage-assets-and-quotas.html`](diagrams/subsystems/storage-assets-and-quotas.html) |
| Result archives, checkpoints & Drive | [ADR 0025](architecture/adr/0025-send-results-of-each-cluster-through-the-controller.md), [ADR 0027](architecture/adr/0027-check-drive-login-before-reading-result-files.md) | [`result-archiving-and-drive.html`](diagrams/subsystems/result-archiving-and-drive.html) |
| Telemetry, retention & usage reports | [ADR 0003](architecture/adr/0003-scheduled-telemetry-retrieval-in-the-controller.md)–[ADR 0007](architecture/adr/0007-compressed-local-telemetry-retention.md) | [`telemetry-and-usage-pipeline.html`](diagrams/subsystems/telemetry-and-usage-pipeline.html) |
| Filing or triaging GitHub issues | [`agents/issue-tracker.md`](agents/issue-tracker.md), [`agents/triage-labels.md`](agents/triage-labels.md) | — |
| Checking Worker / Storage TLA+ models | [`workflows/verification/verify-campaign-worker.md`](workflows/verification/verify-campaign-worker.md), [`verify-campaign-storage.md`](workflows/verification/verify-campaign-storage.md) | — |
| Reviewing shipped MCP agent skills | [`workflows/plugin-skills/`](workflows/plugin-skills/dispatch.md) | — |

## Architecture Decision Records (ADRs)

### Telemetry & Archive
- [0003 — Scheduled telemetry retrieval in the controller](architecture/adr/0003-scheduled-telemetry-retrieval-in-the-controller.md)
- [0004 — Cluster session idle timeout](architecture/adr/0004-cluster-session-idle-timeout.md)
- [0005 — Local telemetry archive](architecture/adr/0005-local-telemetry-archive.md)
- [0007 — Compressed local telemetry retention](architecture/adr/0007-compressed-local-telemetry-retention.md)

### Core Contract, Identity & Interfaces
- [0009 — Headless campaign controller](architecture/adr/0009-headless-campaign-controller.md)
- [0010 — Repository identity and documentation layout](architecture/adr/0010-repository-identity-and-documentation-layout.md) *(layout superseded by 0031)*
- [0011 — Controller module ownership](architecture/adr/0011-controller-module-ownership.md)
- [0012 — Retire the cluster dashboard routes](architecture/adr/0012-retire-the-cluster-dashboard-routes.md)
- [0015 — One MCP endpoint in the controller](architecture/adr/0015-one-mcp-endpoint-in-the-controller.md)
- [0031 — Separate human-facing docs from agent and internal docs](architecture/adr/0031-documentation-separation.md)

### Storage, Assets & Quotas
- [0013 — Content-addressed campaign storage](architecture/adr/0013-content-addressed-campaign-storage.md)
- [0014 — Storage index and lifetimes](architecture/adr/0014-storage-index-and-lifetimes.md)
- [0016 — Pinned assets and retryable refusals](architecture/adr/0016-pinned-assets-and-retryable-refusals.md)
- [0017 — Persistent Unity assets](architecture/adr/0017-persistent-unity-assets.md)
- [0018 — Scratch asset verification](architecture/adr/0018-scratch-asset-verification.md)
- [0019 — Home-first assets and idle retirement](architecture/adr/0019-home-first-assets-and-idle-retirement.md)
- [0026 — Managed storage on each cluster](architecture/adr/0026-managed-storage-on-each-cluster.md)
- [0028 — Report quota pools across clusters](architecture/adr/0028-report-quota-pools-across-clusters.md)

### Scheduling, Multi-Cluster, Staging & Submission Reliability
- [0020 — GPU options and work pools](architecture/adr/0020-gpu-options-and-work-pools.md)
- [0021 — Uploads outside the Worker pass](architecture/adr/0021-uploads-outside-the-worker-pass.md)
- [0022 — Cluster name, neutral GPU request, and shared connection](architecture/adr/0022-cluster-name-neutral-gpu-request-shared-connection.md)
- [0023 — One lane for each cluster](architecture/adr/0023-one-lane-for-each-cluster.md)
- [0024 — Fit jobs to the remaining hours](architecture/adr/0024-fit-jobs-to-the-remaining-hours.md)
- [0025 — Send results of each cluster through the controller](architecture/adr/0025-send-results-of-each-cluster-through-the-controller.md)
- [0027 — Check Drive login before reading result files](architecture/adr/0027-check-drive-login-before-reading-result-files.md)
- [0029 — Reconcile ended jobs after a lost reply](architecture/adr/0029-reconcile-ended-jobs-after-a-lost-reply.md)
- [0030 — Send job script with submission](architecture/adr/0030-send-job-script-with-submission.md)

## Workflow mirrors

- **Verification:** [`verify-campaign-worker.md`](workflows/verification/verify-campaign-worker.md), [`verify-campaign-storage.md`](workflows/verification/verify-campaign-storage.md), [`storage-operations/`](workflows/verification/storage-operations/overview.md)
- **Plugin skills:** [`allocations.md`](workflows/plugin-skills/allocations.md), [`connect.md`](workflows/plugin-skills/connect.md), [`dispatch.md`](workflows/plugin-skills/dispatch.md), [`doctor.md`](workflows/plugin-skills/doctor.md), [`get-feedback.md`](workflows/plugin-skills/get-feedback.md)
