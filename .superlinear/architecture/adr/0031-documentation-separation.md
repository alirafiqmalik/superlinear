# Separate human-facing documentation from agent and internal documentation

Accepted on 2026-12-30.

Supersedes the documentation-layout paragraphs of [ADR 0010](0010-repository-identity-and-documentation-layout.md). Repository identity (`superlinear`) and plugin/service/MCP identity (`unity-hpc`, `unity-hpc-controller`) remain unchanged.

The repository separates documentation and verification assets into three tracked top-level locations by audience and purpose:

- **`docs/`** — Strictly human-facing, end-user documentation for operating and integrating with the controller: `docs/guides/` (setup and operator guides), `docs/reference/` (canonical campaign, managed storage, and runner contracts), `docs/research/` (dated cluster measurements and limits), and `docs/assets/` (generated end-user figures, data, and icons).
- **`.superlinear/`** — Agent-facing conventions, internal architecture, ADRs, human-reviewable mirrors of workflow skills, and self-contained architecture/workflow diagrams generated with `/diagram-design`:
  - `.superlinear/INDEX.md` — single lookup index across all internal documents, ADRs, workflows, and diagrams.
  - `.superlinear/agents/` — canonical contributor-agent rules (`domain.md`, `issue-tracker.md`, `triage-labels.md`) plus mirrored `AGENTS.md` and `CONTEXT.md`.
  - `.superlinear/architecture/` — ADRs (`adr/`), mirrored `ARCHITECTURE.md`, and mirrored `controller-modules.md`.
  - `.superlinear/workflows/` — human-reviewable Markdown mirrors of verification skills (`verification/`) and shipped plugin skills (`plugin-skills/`).
  - `.superlinear/diagrams/` — self-contained HTML+SVG diagrams organized under `architecture/`, `workflows/`, and `subsystems/`.
- **`.tests/`** — Unified, tracked verification and test control center containing `tests/`, `verification/`, `formal-verification/`, `run.sh`, and `INDEX.md`.

Setup, configuration, CI, runtime plugin manifests, executable scripts, and tool-discovered files remain in their original locations outside `.superlinear/`: `.claude-plugin/`, `.codex-plugin/`, `.github/`, `.gitignore`, `scripts/`, `skills/`, `.claude/skills/`, `README.md`, `CONTRIBUTING.md`, `LICENSE`, `examples/`, `AGENTS.md`, `CONTEXT.md`, `ARCHITECTURE.md`, `controller/README.md`, and `tests/`.

Because root discovery files and `controller/README.md` are required by coding agents, existing tests, and end-user links, they stay canonical in place and are mirrored in `.superlinear/` with provenance notes. Similarly, `tests/` remains in place for existing CI workflows while `.tests/` provides a single control center for unit, verification, and formal checks.

This layout change modifies no runtime behavior, HTTP route, MCP tool, or campaign contract from [ADR 0009](0009-headless-campaign-controller.md).
