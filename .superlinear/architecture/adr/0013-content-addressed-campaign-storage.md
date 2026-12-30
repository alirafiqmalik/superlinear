# Separate campaign state from experiment bytes

Accepted on 2026-12-19. See [Import and retire legacy archives](../../../docs/guides/operate.md#import-and-retire-legacy-archives).

The controller tracks campaigns, stages immutable experiment bundles, and delivers verified results. These objects have different identities and lifetimes. A campaign ID identifies tasks and their attempts. A bundle digest identifies the ordered file inventory. A file digest identifies bytes that can be shared across bundles. The campaign journal should keep references to those bytes and answer scheduling and status questions from indexed records.

This decision revises the storage ownership in [ADR 0009](0009-headless-campaign-controller.md) and replaces the full-declaration listing in [ADR 0011](0011-controller-module-ownership.md). It uses the headless campaign contract and the existing remote source cache.

SQLite keeps the journal, references, and inventories transactional. Keeping large BLOBs in the journal couples payload writes and backups to the Worker. A separate WAL database needs its own recovery protocol because cross-database commits are not atomic as a set. Files allow streaming and consume space independently of SQLite compaction. [SQLite WAL](https://sqlite.org/wal.html) and [SQLite VACUUM](https://sqlite.org/lang_vacuum.html).

## Why the current controller grows

Acceptance inventories a local directory, writes `bundle.tar.gz` and `declaration.json` under the campaign ID, and inserts the declaration into SQLite. The SQLite row includes the full file inventory alongside mutable state. Reusing a remote snapshot still creates another local archive. A new task selection can change one file and cause another copy of every input. Terminal campaigns have no campaign storage retention policy.

A read-only inventory of one deployment on 2026-12-06 measured 105.8 GiB across 1,983 campaign directories. Bundle archives accounted for 95.0 GiB, retrieved results and diagnostics for 7.4 GiB, and JSON declarations for 3.5 GiB. Around 99% of archive bytes belonged to campaigns whose tasks were all terminal. The Telemetry archive and deployment backups have separate lifetimes.

The acceptance records identified 1,258 distinct bundle digests across 1,977 archives. One archive per known digest would remove about 26.2 GiB of copies and leave 68.5 GiB of archives. For each digest, the audit matched an acceptance event to a declaration and recomputed the inventory hash. The inventories describe 82.0 GiB of uncompressed input at one copy per bundle and 3.33 GiB at one copy per file digest. Six archives lacked acceptance records. Inventory files, filesystem overhead, and intentional replicas add to the payload total.

Most of the 2.85 GiB campaign journal was encoded declaration text. The listing decodes that text for every campaign and builds a complete JSON string and response buffer. The Worker also reads wide declarations for placement and reconciliation and scans their pages for active campaign IDs. Direct artifact downloads already stream from disk. Local staging streams the archive into a hash, even for a warm remote snapshot. Those reads can raise the service's filesystem cache.

## Proposed ownership

| Object | Durable identity and owner |
| --- | --- |
| Campaign state | The campaign journal owns the campaign ID, request hash, state, bundle digest, and frozen backend and policy fields. Indexed records hold task commands, dependencies, attempts, hardware locks, Result cursors, and artifact receipts. Each task command has one authoritative record. |
| Experiment bundle | The bundle inventory records ordered paths, file digests, sizes, and modes. Each distinct inventory is stored once per bundle digest. The runner selects the files its task needs. A file object is stored once per SHA-256 within the deployment. Path and mode belong to the inventory, so identical bytes can appear under different names or modes. |
| Retrieved result | The controller verifies the declared output and records the receipt under the campaign, task, attempt, and path. The receipt records the digest, size, and verified location. A configured archive can assume custody after a checksum-verified handoff. The controller retains the receipt and can deliver the bytes through the artifact interface. |
| Staging copy | Temporary archives and extracted snapshots can be rebuilt from their verified bundle inputs. The controller tracks which copies active operations use and budgets local staging space. |

## Interfaces and lifecycle

- Bundle intake streams files through SHA-256 and writes a verified inventory. It publishes complete objects atomically before a transaction records a campaign reference. Publication and reclamation coordinate around durable references and in-flight transfers. An interruption before acceptance can leave an unreferenced object eligible for a later audit. Resending an accepted campaign ID and the same request hash returns the recorded campaign.
- The Planner reads a bundle identity and the declaration's resource requests. It reads indexed scheduling history from the Telemetry archive. The runner verifies the expected declaration and bundle digest independently when collecting a result. It can verify source identity without repeating placement.
- Campaign lists, task lists, and Result events have row and byte limits and read indexed records. A Worker pass reads the fields needed for active tasks and uses the stored bundle identity for staging. Explicit bundle inspection and artifact delivery stream bytes. Warm remote staging checks the manifest marker and uses the existing snapshot. Cold staging assembles the transport archive with bounded buffers.
- Waiting tasks, uncertain attempts, retries, and in-flight transfers keep their inputs available. A terminal campaign retains its declaration and evidence references. Reclamation of a local copy requires policy authorization and a verified recoverable copy wherever policy requires retention. If a retained object has one copy, that copy stays pinned. Disk accounting includes pinned bytes and reserves enough space for transfers already in progress.

The staged implementation keeps inventories in SQLite and file bytes in `bundle-objects/`. The campaign lock covers publication and local readers, import, retirement, and the orphan scan. The Worker transfers a private archive if it needs to populate the remote cache. Ordinary status reads use indexed records. Runners can request the full source inventory with `GET /api/v1/campaigns/{id}?include_files=true`. Ordinary detail, submit, and cancel replies preserve the declaration and bundle identity while omitting the file list. Registered input objects and scientific results remain recoverable from the local store or its verified backup.

## Incremental transition

1. Introduce indexed campaign and task reads. Move the Worker, HTTP, CLI, MCP tools, and runners to those reads. Test stable cursor order, filters, and page limits against an old journal. Keep the existing detail interface available for callers that still require a full declaration during the cutover.
2. Add file-addressed intake for new bundles. Keep the canonical inventory hash and acceptance identity. Test idempotent reimport, changed bytes at the same path, a crash between publication and acceptance, and a concurrent transfer during reclamation. Verify cold and warm staging with the local-shell transport.
3. Import existing bundles in bounded batches. Stream each archive, check every path, mode, size, and file digest, and verify the accepted bundle and request hashes before recording references. Run a restore drill for journal IDs, attempts, artifact receipts, and Result cursors before retiring any legacy copy. Preserve the original archive while an active campaign relies on its legacy staging marker. Account for archives without journal records in the migration report.
4. Add explicit result handoff and storage limits after the import can report where every retained object is recoverable. Update the HTTP contract, CLI examples, MCP schemas, and runner skills with the new interfaces.

The Worker still records a submission intent before invoking Slurm. Reconciliation fences uncertain attempts, and completion requires the declared outputs and hardware evidence. Apply the [Worker verification checks](../../../.claude/skills/verify-campaign-worker/SKILL.md) when switching its journal reads.

An offline prototype imported the files from two existing archives, reconstructed both inventories and their accepted request hashes, and reimported one bundle without adding any file objects. The import check compares the archive bytes with the recorded inventory. The full inventory audit relies on the recorded file hashes and sizes.

Report unique bytes, referenced bytes, and pinned bytes by object type. Record request route, rows, response bytes, duration, and disconnects. Sample service anonymous memory, file cache, and swap so operators can tie a change to Python allocations or file traffic. Verification should show that a fixed page uses the same memory as archived campaign history grows.
