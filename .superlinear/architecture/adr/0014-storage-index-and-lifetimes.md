# Index owned storage and give every write a lifetime

Accepted on 2026-12-19. Steps 1 and 2 cover the controller's source snapshots. The [managed storage contract](../../../docs/reference/managed-campaign-storage.md) adds independent quota pools, allocated scratch and per-attempt result retention. General claims and automatic scratch renewal remain proposed.

The shared PI work quota fills again and again. Each time, the operator asks an agent why. The agent runs serial `du` over NFS, guesses which folders can go, and asks before each removal. This ADR makes storage a measured, attributed, and reclaimable resource. It builds on the reachability-based reclamation in [Placement without managed storage](../../../docs/reference/managed-campaign-storage.md#placement-without-managed-storage) and on [ADR 0013](0013-content-addressed-campaign-storage.md).

## What a measurement showed

A read-only scan of the three owned roots on 2026-12-19 took 811 seconds with 32 threads. It read 3.2 million directories and 7.1 million files, without errors. A serial `du` of the same roots did not finish in 25 minutes.

| Item | Size | Note |
| --- | --- | --- |
| PI work quota | 817 of 1,000 GiB | `df` on the PI directory, instant |
| Owned roots | 451 GiB | The scan |
| Other users of the allocation | 366 GiB | Quota total minus owned roots; not scanned by policy |
| Model caches in three project folders | 254 GiB | Two new folders added 115 GiB on one day; 15 GiB were duplicate blobs |
| Controller remote root | 111 GiB | 6.5 million files in 3.0 million directories |
| Controller source cache | 84 GiB | 1,468 snapshots; two campaigns were unfinished |
| Controller campaign directories | 14 GiB | 1,506 directories |
| An idle runtime under the controller root | 13 GiB | Last write two months before |
| Package caches (`uv`, `pip`) | 16 GiB | Rebuildable |
| Temporary folders from direct agent runs | 0.6 GiB | 25 folders with more than 100,000 directories, no record of owner or purpose |

The quota filled because of four faults. Each fault is a missing decision, not a missing command.

1. **No write has a lifetime.** The controller publishes a source snapshot for nearly every campaign and never removes one ("No automatic cache deletion applies"). Direct agent runs create folders that nothing records.
2. **Nothing records who wrote a folder.** A scan sees bytes but cannot say which project, campaign, or runtime they serve. Each review must rebuild that knowledge.
3. **No signal comes before the operator sees the quota.** Free space and growth are not watched. The first sign is a full quota.
4. **Measurement is a slow command, not a stored index.** Millions of small files on VAST make a serial scan take tens of minutes. An agent cannot answer "why" in one call.

## Decision

Treat storage like the Telemetry archive: the controller measures on a schedule, keeps history locally, and answers questions from that history.

| Part | Owner | Behavior |
| --- | --- | --- |
| Quota reading | Controller, through Cluster access | One bounded `df` of the PI work directory on each Catalog refresh. The controller records total, used, and free with the time. *Amended: quota reads run on their own 1800 s schedule.* |
| Storage scan | Controller, detached on the login node | A stdlib Python scanner that the controller writes to `<remote_root>/storage-index/` and starts with `nohup setsid nice`. It reads only the configured owned roots, in parallel, never follows symlinks, never crosses a filesystem, and counts a hard-linked file once. It writes a compressed index there. It runs daily and on request; a dropped SSH connection loses nothing. |
| Storage index | `$UNITY_HPC_DATA/controller/storage-index.db`, one module (`controller/storage_index.py`) | Each scan stores item rows to a fixed depth: bytes, file and directory counts, and the newest write. The difference of two scans gives growth per item. |
| Storage class | Operator settings (unshipped) and the controller | Each top-level item has one class: `controller`, `runtime`, `model-cache`, `dataset`, or `scratch`. The controller classifies its own paths. A pattern list classifies the others. An item with no class is **unclaimed**. |
| Lifetime | The class | `controller`: reachable from the campaign journal (an unfinished campaign, an uncertain attempt, or an unretrieved output) or inside a grace period. `scratch`: a time limit set when it is claimed. `runtime`, `model-cache`, `dataset`: kept until the operator releases them; the report shows the last campaign that used each. |
| Reclamation | `hpc-storage reclaim` and `reclaim --apply` | A plan lists each removable item with its evidence and size. `apply` removes only the items of one plan, only under owned roots, and records each removal. Controller items can be removed automatically after the operator enables it. Other classes need an approved plan. |
| Signals | Controller events, `unity_doctor`, mail | An event and a warning when free space falls under the headroom, or when owned growth in 24 hours passes a limit. Admission already refuses a campaign that would cross the headroom when `storage_locations` is set. |

### What the operator and agents see

One command and one MCP tool action answer the question in one call, from the index. The sizes below come from the 2026-12-19 scan. The 7-day column is an estimate, because no earlier index exists.

```text
$ hpc-storage
PI work quota       817 / 1000 GiB (82%)   free 183 GiB   +118 GiB in 7 days
  owned roots       451 GiB   indexed 2 h ago
  other users       366 GiB   not scanned (policy)

  class         size     7 days     removable
  model-cache   254 GiB  +115 GiB    15 GiB duplicate blobs
  controller    111 GiB   +21 GiB    98 GiB not reachable from unfinished campaigns
  runtime        66 GiB    +2 GiB    16 GiB package caches
  dataset        15 GiB      0
  unclaimed     0.6 GiB  +0.6 GiB    25 folders

Largest growth: <project-a>/hf +58 GiB, <project-b>/qwen-hf +57 GiB (2026-12-18)
Next: hpc-storage plan
```

The `doctor` skill routes every space or quota question to this status. The MCP tool `unity_storage` offers `status` (with `path` for one folder), `scan`, and `reclaim` (a plan, or `apply: true`). An agent never runs `du` or `find` over the allocation. The tool is served by the controller's one MCP endpoint ([ADR 0015](0015-one-mcp-endpoint-in-the-controller.md)), so every agent session sees it.

### Direct agent runs

A folder that an agent creates for a direct run gets a claim first: `hpc-storage claim <name> --class scratch --days 7`. The claim records the project, the purpose, and the expiry, and makes the folder under an owned root. When the run needs no persistence, the claim uses a `/scratch` workspace instead of `/work`. Unity gives each user a 15 TB scratch allowance with workspaces that expire after at most 30 days, and `/scratch` has no snapshots. Temporary data then cannot fill the shared 1,000 GiB quota.

## Incremental delivery

1. **Measure and explain.** Quota reading, the scheduled scan, the Storage index, `hpc-storage status`, `unity_storage status`, the `doctor` skill, and the headroom signal. Success: the operator's question gets an answer in one call, with the growth attributed to items.
2. **Controller lifetimes.** Plan and apply for the controller class: unreferenced source snapshots and terminal campaign directories with verified receipts. Dry run first, then automatic. ADR 0013 then removes most of the growth at its source.
3. **Claims and expiry (not built).** `hpc-storage claim`, the unclaimed report, expiry plans for `scratch`, and one shared model cache per allocation with duplicate blobs linked. (`hpc-storage` ships `status`, `ls`, `scan`, `policy`, and `reclaim`.)
4. **Scratch placement (not built).** Measure job I/O on a scratch workspace from compute nodes. If it qualifies, place `scratch`-class items and campaign working directories there, and extend workspaces for unfinished campaigns.

## Consequences

- The scan reads only owned roots. The figure for other users is a difference and has no breakdown. The report says so.
- The index is one day old at most. A scan on request gives a fresh reading in minutes, not a full session.
- Fewer small files (ADR 0013, retention) make each scan faster.
- New glossary terms: **Storage index**, **Storage class**, **Claim**, **Unclaimed**.

## Open decisions

- Headroom and growth limits for the signal.
- Whether controller-class reclamation runs automatically from the first release or after a period of dry-run reports.
- The grace period for unreferenced source snapshots.
- Whether `/scratch` qualifies for campaign job I/O.
