#!/usr/bin/env bash
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PRUNE="$HERE/../scripts/hpc-remote-prune"
LOCAL_RETENTION="$HERE/../scripts/hpc-local-retention"
ROLLUP="$HERE/rollup.py"

DATA_DIR="${UNITY_HPC_DATA:-${XDG_DATA_HOME:-$HOME/.local/share}/unity-hpc}"
DEST="$DATA_DIR/telemetry/"
SRC="${UNITY_TELEMETRY_SRC:-}"
if [ -z "$SRC" ]; then
    echo "sync: UNITY_TELEMETRY_SRC must name the telemetry source; set it from a validated project .env or the environment." >&2
    exit 2
fi
LOCK="$DATA_DIR/locks/sync.lock"

mkdir -p "$DATA_DIR/locks" "$DEST"

exec 9>"$LOCK"
if ! flock -n 9; then
    echo "sync already running — skipping pull and rollup"
    exit 0
fi

[ -n "${UNITY_HPC_SYNC_SLEEP:-}" ] && sleep "$UNITY_HPC_SYNC_SLEEP"

echo "sync: pulling $SRC -> $DEST"

PROBE="$(mktemp)"
trap 'rm -f "$PROBE"' EXIT

set +e
rsync -a --dry-run "$SRC" "$DEST" >"$PROBE" 2>&1
DRYRUN_RC=$?
set -e

if [ "$DRYRUN_RC" -ne 0 ]; then
    echo "sync: dry-run rsync failed (rc=$DRYRUN_RC) — aborting before any pull" >&2
    echo "sync: dry-run output:" >&2
    cat "$PROBE" >&2
    exit "$DRYRUN_RC"
fi

set +e
rsync -a "$SRC" "$DEST"
PULL_RC=$?
set -e
if [ "$PULL_RC" -ne 0 ]; then
    echo "sync: real pull failed (rc=$PULL_RC)" >&2
    exit "$PULL_RC"
fi

python3 "$ROLLUP" --no-lock

set +e
python3 "$PRUNE" "$SRC"
PRUNE_RC=$?
set -e
if [ "$PRUNE_RC" -ne 0 ]; then
    echo "sync: remote prune failed (rc=$PRUNE_RC) — local archive is intact" >&2
fi

if [ -z "${UNITY_SNAPSHOT_SRC+x}" ]; then
    SNAP_SRC="$(printf '%s' "${SRC%/}" | sed 's#/telemetry$#/snapshot.csv#')"
    [ "$SNAP_SRC" = "${SRC%/}" ] && SNAP_SRC=""
else
    SNAP_SRC="$UNITY_SNAPSHOT_SRC"
fi
if [ -n "$SNAP_SRC" ]; then
    set +e
    rsync -a "$SNAP_SRC" "$DATA_DIR/snapshot.csv"
    SNAP_RC=$?
    set -e
    if [ "$SNAP_RC" -eq 0 ]; then
        echo "sync: snapshot.csv updated from $SNAP_SRC"
    else
        echo "sync: no snapshot.csv at $SNAP_SRC (rc=$SNAP_RC) — header stays on the last one" >&2
    fi
fi

python3 "$LOCAL_RETENTION" --days "${UNITY_HPC_LOCAL_RETENTION_DAYS:-90}" \
    --apply --no-lock

echo "sync: done"
