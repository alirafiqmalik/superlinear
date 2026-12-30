# Campaign status

## Sub-features

Campaign pages support limits, cursors, and campaign or task state filters. HTTP offers a state route and a full detail route for one campaign ID.

## How to get to it (user POV)

Run `scripts/hpc-campaign list --limit 1 --task-state waiting`, then pass `next_cursor` to `--after` for the next page.

## Driving it with the journey

Submit two waiting campaigns through HTTP. Verify the CLI lists the newest first, the filtered cursor reaches the other campaign, and list summaries omit declarations. Check `/state` for the first campaign.

## Gotchas

A task's `waiting` state uses `--task-state`. The campaign's state is `accepted`. The detail route omits `bundle_manifest.files` unless `?include_files=true` is passed.
