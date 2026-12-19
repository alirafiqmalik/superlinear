# Migrate campaign bundle storage

The controller stores campaign state, bundle inventories, and references in SQLite. It stores the file bytes once per digest on the controller's filesystem. File retirement can release disk space independently of SQLite compaction. The [storage decision](adr/0013-content-addressed-campaign-storage.md) explains the layout.

## Plan and back up

Use the candidate checkout against an isolated copy first. Use the existing `$UNITY_HPC_DATA` only for production inspection and an approved cutover.

```sh
scripts/hpc-campaign-storage --data-dir "$UNITY_HPC_DATA" plan --limit 25
```

Pass `next_cursor` as `--after` to continue. The plan reports legacy file bytes and untracked campaign directories. A directory without a journal row needs separate identification. Keep its existing files.

Take a consistent SQLite backup and a verified copy of the referenced files and retrieved results. Stop the old controller before changing its local data. Allow room for the backup, new objects, and SQLite's write-ahead log. A batch can grow the filesystem before retirement releases any space.

## Import and verify

When ready to rehearse, run the commands against the copied data directory. Choose a completed campaign from the plan.

```sh
scripts/hpc-campaign-storage --data-dir "$STAGED_DATA" import --reserve-mib 10240 "$CAMPAIGN_ID"
scripts/hpc-campaign-storage --data-dir "$STAGED_DATA" retire "$CAMPAIGN_ID"
```

Import checks the stored request hash and streams the archive against the accepted inventory. It records the old archive digest and retains the original files. An interrupted import can be retried with the same ID. Apply the command in small batches and inspect the outcome for each ID. Active campaigns can be imported while retaining their legacy archives.

Restore from the new journal, bundle objects, and result files into a separate directory. Rebuild and check the accepted inventory, compare task order and attempts, resume at a recorded Result cursor, and verify a retrieved artifact against its receipt. Confirm the restored controller can stage both a cold and a warm bundle with the local-shell adapter.

## Retire verified copies

`retire` previews candidates and the sum of file lengths. Apply rechecks the current terminal state, bundle bytes, archive digest, and any declaration copy under the campaign lock. A mismatch holds those files for inspection.

```sh
scripts/hpc-campaign-storage --data-dir "$STAGED_DATA" retire --apply "$CAMPAIGN_ID"
scripts/hpc-campaign-storage --data-dir "$STAGED_DATA" sweep-orphans
```

On a rehearsal copy, check the full campaign detail, receipts, Result cursors, and downloaded artifacts again after applying retirement. The orphan preview lists only unreferenced content files and interrupted publication files. Orphan apply recomputes reachability under the campaign lock. Result files, registered bundle objects, and untracked legacy directories stay pinned.

Schedule live retirement after the verified restore and operator approval. Keep old archives that a legacy consumer requires byte for byte. A rewritten SQLite record frees pages for reuse. Compacting the physical journal is a separate operation and requires checking task order and Result cursors over the restored copy.

## Cut over

Run the candidate controller against the verified data. Run the HTTP round trip and check existing Slurm attempts before processing fresh submissions. Use the [storage operations skill](../.claude/skills/verify-campaign-storage-operations/SKILL.md) and the [formal checks](../.claude/skills/verify-campaign-storage/SKILL.md) for the staged release. After the candidate writes new attempts, retain its current journal for recovery so a restore preserves those submissions.
