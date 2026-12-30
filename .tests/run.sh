#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
PY="${PYTHON:-python3}"
export PYTHONDONTWRITEBYTECODE=1

_CLEANUP_DIR=""
cleanup() {
  if [[ -n "$_CLEANUP_DIR" ]]; then
    rm -rf -- "$_CLEANUP_DIR"
  fi
}
trap cleanup EXIT

usage() {
  cat <<'EOF'
Usage: .tests/run.sh [command] [args...]

Control center for superlinear unit tests, verification journeys, and TLC formal checks.

Commands:
  all                          Run tests, verification, and formal checks (default)
  tests [pytest-args...]       Run unit/integration pytest suite (.tests/tests/)
  verification [evidence-dir]  Run manifest, figure, parity, doc/safety, contract, and storage-ops checks
  formal [--model] [--traces]  Run TLC storage & worker model checkers plus random walks
  list                         List suites and environment variables
  -h, --help                   Show this help

Environment variables:
  PYTHON                 Python interpreter (default: python3)
  JAVA                   Java 11+ binary for TLC (default: java on PATH)
  TLA2TOOLS_JAR          Path to pinned tla2tools.jar v1.7.4
  CAMPAIGN_WORKER_WALKS  Number of random walks in test_campaign_worker_walks.py
EOF
}

run_tests() {
  echo "==> [tests] pytest .tests/tests"
  (cd "$REPO_ROOT" && "$PY" -B -m pytest -p no:cacheprovider .tests/tests -q -ra --tb=short "$@")
}

run_verification() {
  local ev="${1:-}"
  echo "==> [verification] plugin manifests"
  (cd "$REPO_ROOT" && "$PY" -m json.tool .claude-plugin/plugin.json >/dev/null && "$PY" -m json.tool .codex-plugin/plugin.json >/dev/null)
  echo "==> [verification] documentation figures"
  (cd "$REPO_ROOT" && "$PY" -B docs/assets/figures.py --check)
  echo "==> [verification] mirror parity, docs, shipping safety, skill, catalog, and runner contract"
  (cd "$REPO_ROOT" && "$PY" -B -m pytest -p no:cacheprovider -q \
    .tests/tests/test_repo_parity.py \
    .tests/tests/test_docs.py \
    .tests/tests/test_shipping_safety.py \
    .tests/tests/test_setup_skill.py \
    .tests/tests/test_plugin_catalog.py \
    .tests/tests/test_runner_contract.py)
  echo "==> [verification] storage-operations live journey"
  if [[ -z "$ev" ]]; then
    _CLEANUP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/superlinear-verify-XXXXXX")"
    ev="$_CLEANUP_DIR/evidence"
  fi
  (cd "$REPO_ROOT" && .tests/verification/storage-operations/scripts/drive "$ev")
  test -s "$ev/drive.txt"
  test -s "$ev/journey.json"
  if [[ -n "$_CLEANUP_DIR" ]]; then
    rm -rf -- "$_CLEANUP_DIR"
    _CLEANUP_DIR=""
  else
    echo "Evidence written to $ev"
  fi
}

run_formal() {
  local model_only=0
  local traces=0
  for arg in "$@"; do
    case "$arg" in
      --model) model_only=1 ;;
      --traces) traces=1 ;;
      *) echo "Unknown formal option: $arg" >&2; exit 2 ;;
    esac
  done
  local s_args=() w_args=() w_env=() rc=0 storage walks
  [[ "$model_only" == 1 ]] && s_args+=(--model) && w_args+=(--model)
  [[ "$traces" == 1 ]] && s_args+=(--traces) && w_env+=(CAMPAIGN_WORKER_TRACES=1)
  cd "$REPO_ROOT"
  # The storage checks and the walks use few cores, so they run beside the Worker checks.
  # The longest one stays in the foreground: an interrupt leaves only short jobs to end.
  _CLEANUP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/superlinear-formal-XXXXXX")"
  "$PY" -B .tests/formal-verification/check_campaign_storage.py "${s_args[@]}" >"$_CLEANUP_DIR/storage" 2>&1 &
  storage=$!
  "$PY" -B -m pytest -p no:cacheprovider -q .tests/formal-verification/test_campaign_worker_walks.py >"$_CLEANUP_DIR/walks" 2>&1 &
  walks=$!
  echo "==> [formal] TLC campaign worker & cluster lanes"
  env "${w_env[@]}" "$PY" -B .tests/formal-verification/check_campaign_worker.py "${w_args[@]}" || rc=1
  echo "==> [formal] TLC campaign storage"
  wait "$storage" || rc=1
  cat "$_CLEANUP_DIR/storage"
  echo "==> [formal] Worker random walks"
  wait "$walks" || rc=1
  cat "$_CLEANUP_DIR/walks"
  return "$rc"
}

run_all() {
  local status_tests="FAIL" status_verify="FAIL" status_formal="FAIL" rc=0
  local self="${BASH_SOURCE[0]}"
  local sub_rc=0

  set +e
  PYTHON="$PY" bash "$self" tests
  sub_rc=$?
  set -e
  if [[ "$sub_rc" -eq 0 ]]; then status_tests="PASS"; else rc=1; fi

  set +e
  PYTHON="$PY" bash "$self" verification
  sub_rc=$?
  set -e
  if [[ "$sub_rc" -eq 0 ]]; then status_verify="PASS"; else rc=1; fi

  set +e
  PYTHON="$PY" bash "$self" formal
  sub_rc=$?
  set -e
  if [[ "$sub_rc" -eq 0 ]]; then status_formal="PASS"; else rc=1; fi

  printf '\n=== .tests/run.sh all summary ===\n'
  printf '  tests:        %s\n' "$status_tests"
  printf '  verification: %s\n' "$status_verify"
  printf '  formal:       %s\n' "$status_formal"
  return "$rc"
}

cmd="${1:-all}"
shift || true
case "$cmd" in
  all) run_all "$@" ;;
  tests) run_tests "$@" ;;
  verification) run_verification "$@" ;;
  formal) run_formal "$@" ;;
  list) usage ;;
  -h|--help|help) usage ;;
  *) echo "Unknown command: $cmd" >&2; usage >&2; exit 2 ;;
esac
