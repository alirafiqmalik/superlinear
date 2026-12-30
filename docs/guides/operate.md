# Operate the controller

## Keep the service running

Complete the [initial setup](../../README.md) and [check SSH access](ssh-access.md).
Keep the service on loopback. Never use `tailscale funnel`.
Stop any instance on the same port before you enable the unit.
Use the same data directory as the foreground instance. Choose a unique unit name.

```sh
export UNITY_HPC_DATA=/absolute/controller-data
scripts/hpc-controller --install-user-service --service-name unity-campaigns
systemctl --user daemon-reload
systemctl --user enable --now unity-campaigns
systemctl --user status unity-campaigns
journalctl --user -u unity-campaigns -f
```

The unit restarts after failure and starts with your systemd user session.
For startup before login, ask the administrator to enable lingering.

## Deploy a new version

Run `scripts/hpc-deploy unity-campaigns` from the checkout you want to deploy.
For a custom port, add `--port PORT`.
The script copies the checkout to a new release, switches `current`, restarts the unit, and waits for health.
Keep one drop-in per unit, `release.conf`. Remove other overrides of `WorkingDirectory`.
The drop-in also gives the Worker up to 220 seconds to end a submission, so a restart does not lose its reply. A stop usually takes some seconds.
Keep the data directory when you change releases.

A version before 0.33.0 cannot submit a task again after a refused submission. Before such a rollback, wait until no `waiting` task has a `rejected` attempt, or cancel its campaign.
Such a version also does not know the start markers in `receipts/`, so it never releases a scratch lease on which version 0.33.0 ran a job.
A version before 0.35.0 runs the campaigns of all clusters in one Worker pass and does not know `manual_login`. Before such a rollback, wait until no campaign of [another cluster](clusters.md) is unfinished.

To roll back, set `PREVIOUS` to the prior release name in the deploy output.
Use your release directory if you passed `--releases`.

```sh
releases="${XDG_DATA_HOME:-$HOME/.local/share}/unity-hpc-releases"
ln -sfn "${PREVIOUS:?set the prior release name}" "$releases/current"
systemctl --user restart unity-campaigns
```

## Configure mail

Send `PATCH /api/v1/backend` with `mail_user` set to one email address.
Use an empty string to disable mail. The change applies at the next submission, including retries.
Slurm sends `END,FAIL,TIME_LIMIT,REQUEUE` notifications even when the controller is offline.
For an existing job, first match the job ID to this controller's journal.
Set `JOB_ID` and `RECIPIENT`, then change only the mail fields on Unity.

```sh
scontrol update JobId="$JOB_ID" MailUser="$RECIPIENT" MailType=END,FAIL,TIME_LIMIT,REQUEUE
```

## Collect telemetry

Skip scheduled collection if you need only project usage.
For each deployment, choose a separate directory under an owned root and a unique tmux session name.

1. Copy [collector.sh](../../cluster-intel/collector.sh) and [collector_parse.py](../../cluster-intel/collector_parse.py) to that directory through the configured SSH alias.
2. Make the script executable. Create `telemetry/` beside it. Keep the writer lock and `last_sample_utc` in place.
3. After each change, copy both files again and compare their SHA-256 digests with the originals.
4. Send the following JSON to `PATCH /api/v1/telemetry/settings`. Replace the alias and path. Keep the trailing slash.

```json
{
	"source": "unity:/owned/cluster-intel/telemetry/",
	"ssh_host": "unity", "ssh_identity": "",
	"session_name": "unity-campaigns", "script_mode": "once",
	"interval_minutes": 15, "schedule_enabled": false
}
```

Send `{"mode":"once"}` to `POST /api/v1/telemetry/script` to collect, retrieve, and summarize one sample.
Check `telemetry.last_run.status` in `GET /api/v1/telemetry` for `ok`.
Then patch `schedule_enabled` to `true` for periodic collection.
The collector uses node-local `/tmp` for temporary files. Set `UNITY_COLLECTOR_TMP` in the remote session to change it.

The first accounting query covers 20 minutes. Later queries overlap the last successful sample by five minutes.
Catch-up stops at seven days. Check the log for gaps. Older accounting requires a separate bounded import if Slurm retains it.
You cannot reconstruct earlier resource snapshots.

Query `GET /api/v1/telemetry/accounting` by `user`, `account`, `partition`, `gpu_type`, `since`, or `until`.
Page with `limit` and `offset`. Match `job_id` to a journal attempt and use the frozen declaration for project details.

## Read usage reports

Run `scripts/hpc-campaign usage /absolute/prepared-bundle` with the recorded `bundle.path`, or call `unity_project_usage`.
The controller checks recorded job identities against Slurm across campaigns and retries.
The default window is 14 days. Use `--days` from 1 to 90. Pass `next_offset` as `--offset` for the next page.
Compare similar finished jobs and check the sample count for each metric.

- Compare elapsed time with walltime and peak step MaxRSS with requested RAM. MaxRSS can describe one task.
- For one GPU, compare peak step VRAM with declared capacity. With `gpu_options`, the report uses the attested GPU size when it can read the attestation and samples.
- For several GPUs, step peaks can combine devices. Check the sampled mean compute use and peak VRAM per device. Gaps can hide activity.

Allocation counts and peaks do not measure time-weighted utilization. Missing measurements remain unknown.

For Unity's account report, set `UNITY_USAGE_IMAP_HOST`, `UNITY_USAGE_IMAP_USER`, and `UNITY_USAGE_IMAP_PASSWORD_FILE` in the service environment.
Point the last variable to a private file with mode 0600 in a directory with mode 0700.
Keep the password out of the environment, arguments, and logs. Set `UNITY_USAGE_IMAP_MAILBOX` to override `INBOX`.
Restart the unit. Run `scripts/hpc-campaign unity-usage-report` or call `unity_gpu_usage_report`.
The controller reads the latest matching email over TLS in read-only mode. Its percentages cover the account for the stated window.

## Import and retire legacy archives

Stop the controller before changing local data. Verify the [backup unit](../reference/backend-campaigns.md#state-and-backups).
Allow space for new objects and the SQLite write-ahead log. Rehearse on an isolated copy first.
Set `STAGED_DATA` to the copy. Pass each `next_cursor` as `--after` until the plan ends.

```sh
scripts/hpc-campaign-storage --data-dir "${STAGED_DATA:?set the rehearsal directory}" plan --limit 25
```

Keep untracked directories and unknown files. Choose a completed campaign with a legacy archive and set `CAMPAIGN_ID`.
Import checks the request and inventory and keeps the originals. Repeat an interrupted import with the same ID.

```sh
scripts/hpc-campaign-storage --data-dir "${STAGED_DATA:?set the rehearsal directory}" import --reserve-mib 10240 "$CAMPAIGN_ID"
scripts/hpc-campaign-storage --data-dir "${STAGED_DATA:?set the rehearsal directory}" retire "$CAMPAIGN_ID"
```

Restore the imported data separately. Check the inventory, task order, attempts, Result event cursor, and artifact digests.
Verify cold and warm staging with the local-shell adapter. Review the retirement preview. Keep archives that other clients need.

```sh
scripts/hpc-campaign-storage --data-dir "${STAGED_DATA:?set the rehearsal directory}" retire --apply "$CAMPAIGN_ID"
scripts/hpc-campaign-storage --data-dir "${STAGED_DATA:?set the rehearsal directory}" sweep-orphans
```

Repeat the restore checks. The last command previews unreferenced objects. Review it separately before adding `--apply`.
For live data, repeat the plan, import, preview, and restore checks with the controller stopped.
Show each removal plan and obtain operator approval before live retirement or orphan removal.
Restart the controller and verify existing attempts before new submissions. Keep the new journal after cutover to preserve new attempts.
