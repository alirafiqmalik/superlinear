import fcntl
import json
import os
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
COLLECTOR = REPO_ROOT / "cluster-intel" / "collector.sh"


@pytest.fixture
def cid(tmp_path):
    d = tmp_path / "cluster-intel"
    (d / "telemetry").mkdir(parents=True)
    return d


def _stub_bin(tmp_path):
    """A bin dir whose SLURM commands print fixtures regardless of args."""
    b = tmp_path / "bin"
    b.mkdir()
    stubs = {
        "sinfo": '#!/usr/bin/env bash\n'
                 'if [[ "$*" == *"GresUsed"* ]]; then\n'
                 '  printf "%-24s%-20s%-10s%-24s%-12s%-12s%-60s%-60s\\n" \\\n'
                 '    "gpu013" "gpu" "mix" "48/16/0/64" "515000" "120000" "gpu:a100:4" "gpu:a100:3";\n'
                 'else echo "gpu|up|145|1676/1612/0/3288|gpu:a100:4"; fi\n',
        "squeue": '#!/usr/bin/env bash\necho "gpu|Priority"\n',
        "unity-slurm-gpu-usage": '#!/usr/bin/env bash\necho "a100 144 / 157 80GB cc 8.0"\n',
        "sacct": '#!/usr/bin/env bash\n'
                 'echo "62009039|acct|gpu|COMPLETED|2026-07-22T10:00:00|2026-07-22T10:05:00|'
                 '2026-07-22T10:45:50|00:40:50|cpu=8,mem=16384M,gres/gpu:a100=1|0:0|1002M"\n',
    }
    for name, body in stubs.items():
        p = b / name
        p.write_text(body)
        p.chmod(0o755)
    return b


def _env(cid, bin_dir):
    env = dict(os.environ)
    env["UNITY_CID"] = str(cid)
    env["PATH"] = f"{bin_dir}:{env['PATH']}"
    return env


def test_sample_writes_valid_jsonl(cid, tmp_path):
    bin_dir = _stub_bin(tmp_path)
    r = subprocess.run(["bash", str(COLLECTOR), "sample"],
                       capture_output=True, text=True, env=_env(cid, bin_dir))
    assert r.returncode == 0, r.stderr
    days = list((cid / "telemetry").glob("20*/resource_state.jsonl"))
    assert days, "sample must write a day-partitioned resource_state.jsonl"
    recs = [json.loads(l) for l in days[0].read_text().splitlines()]
    kinds = {rec["kind"] for rec in recs}
    assert {"partition", "gpu_type", "node"} <= kinds
    assert (days[0].parent / "task_runs.jsonl").exists()
    node = next(r for r in recs if r["kind"] == "node")
    assert node["mem_mb_free"] == 120000 and node["mem_mb_total"] == 515000
    assert node["gpus_idle"] == 1


def test_seff_efficiency_only_recorded_for_terminal_jobs(cid, tmp_path):
    bin_dir = _stub_bin(tmp_path)
    (bin_dir / "sacct").write_text(
        '#!/usr/bin/env bash\n'
        'echo "111|acct|gpu|RUNNING|2026-07-22T10:00:00|2026-07-22T10:05:00||'
        '00:05:00|cpu=8,mem=16384M|0:0|500M"\n'
        'echo "222|acct|gpu|COMPLETED|2026-07-22T10:00:00|2026-07-22T10:05:00|'
        '2026-07-22T10:45:50|00:40:50|cpu=8,mem=16384M|0:0|1002M"\n'
        'echo "333|acct|gpu|CANCELLED by 12345|2026-07-22T10:00:00|2026-07-22T10:05:00|'
        '2026-07-22T10:10:00|00:05:00|cpu=8,mem=16384M|0:15|300M"\n'
        'echo "444|acct|gpu||2026-07-22T10:00:00|2026-07-22T10:05:00||'
        '00:05:00|cpu=8,mem=16384M|0:0|500M"\n'
    )
    (bin_dir / "sacct").chmod(0o755)
    (bin_dir / "seff").write_text(
        '#!/usr/bin/env bash\n'
        'case "$1" in\n'
        '  111) echo "CPU Efficiency: 0.00% of 00:05:00 core-walltime"; '
        'echo "Memory Efficiency: 0.00% of 16.00GB";;\n'
        '  222) echo "CPU Efficiency: 55.00% of 00:40:50 core-walltime"; '
        'echo "Memory Efficiency: 12.00% of 16.00GB";;\n'
        '  333) echo "CPU Efficiency: 0.00% of 00:05:00 core-walltime"; '
        'echo "Memory Efficiency: 0.00% of 16.00GB";;\n'
        '  444) echo "CPU Efficiency: 0.00% of 00:05:00 core-walltime"; '
        'echo "Memory Efficiency: 0.00% of 16.00GB";;\n'
        'esac\n'
    )
    (bin_dir / "seff").chmod(0o755)
    r = subprocess.run(["bash", str(COLLECTOR), "sample"],
                       capture_output=True, text=True, env=_env(cid, bin_dir))
    assert r.returncode == 0, r.stderr
    days = list((cid / "telemetry").glob("20*/task_runs.jsonl"))
    assert days
    recs = {json.loads(l)["job_id"]: json.loads(l)["used"]
            for l in days[0].read_text().splitlines()}
    assert recs["111"]["cpu_eff_pct"] is None, \
        "RUNNING job must not report a measured efficiency"
    assert recs["111"]["mem_eff_pct"] is None
    assert recs["222"]["cpu_eff_pct"] == 55.0, \
        "COMPLETED job keeps its measured efficiency"
    assert recs["222"]["mem_eff_pct"] == 12.0
    assert recs["333"]["cpu_eff_pct"] == 0.0, \
        "a genuine 0.0 on a terminal (CANCELLED by <uid>) job is kept, not treated as missing"
    assert recs["333"]["mem_eff_pct"] == 0.0
    assert recs["444"]["cpu_eff_pct"] is None, \
        "an empty state must be treated as non-terminal, not crash the sample"
    assert recs["444"]["mem_eff_pct"] is None


def test_seff_enrichment_has_a_bounded_terminal_job_budget(cid, tmp_path):
    bin_dir = _stub_bin(tmp_path)
    calls = tmp_path / "seff-calls"
    (bin_dir / "sacct").write_text(
        "#!/usr/bin/env bash\n"
        "for i in $(seq 1 14); do\n"
        "  state=COMPLETED; [ \"$i\" -eq 14 ] && state=RUNNING\n"
        "  printf '10%02d|alice|acct|gpu|%s|2026-07-22T10:00:00|"
        "2026-07-22T10:05:00|2026-07-22T10:45:50|00:40:50|"
        "cpu=8|0:0|100M|01:00:00\\n' \"$i\" \"$state\"\n"
        "done\n"
    )
    (bin_dir / "sacct").chmod(0o755)
    (bin_dir / "seff").write_text(
        '#!/usr/bin/env bash\n'
        'echo "$1" >> "$SEFF_CALLS"\n'
        'echo "CPU Efficiency: 55.00%"\n'
    )
    (bin_dir / "seff").chmod(0o755)
    env = _env(cid, bin_dir)
    env["SEFF_CALLS"] = str(calls)
    result = subprocess.run(["bash", str(COLLECTOR), "sample"],
                            capture_output=True, text=True, env=env)
    assert result.returncode == 0, result.stderr
    queried = calls.read_text().splitlines()
    assert len(queried) <= 12
    assert "1014" not in queried, "running jobs have no final efficiency"
    assert "1013" in queried, "the newest terminal job gets the budget"


def test_once_exits_cleanly_when_lock_held(cid, tmp_path):
    bin_dir = _stub_bin(tmp_path)
    lock_path = cid / "collector.lock"
    lock = open(lock_path, "w")
    fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
    try:
        r = subprocess.run(["bash", str(COLLECTOR), "once"],
                           capture_output=True, text=True, env=_env(cid, bin_dir))
        assert r.returncode == 0
        assert "already running" in (r.stdout + r.stderr).lower()
        assert not list((cid / "telemetry").glob("20*/resource_state.jsonl")), \
            "the singleton must not write while another holds the lock (I1)"
    finally:
        fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
        lock.close()


def test_once_writes_when_lock_free(cid, tmp_path):
    bin_dir = _stub_bin(tmp_path)
    r = subprocess.run(["bash", str(COLLECTOR), "once"],
                       capture_output=True, text=True, env=_env(cid, bin_dir))
    assert r.returncode == 0, r.stderr
    assert list((cid / "telemetry").glob("20*/resource_state.jsonl"))


def _failing_rm(bin_dir):
    """An `rm` that fails as NFS does when `.nfs*` files remain."""
    rm = bin_dir / "rm"
    rm.write_text('#!/usr/bin/env bash\n'
                  'echo "rm: cannot remove \'$*\': Directory not empty" >&2\nexit 1\n')
    rm.chmod(0o755)


def test_once_keeps_its_scratch_on_the_configured_local_directory(cid, tmp_path):
    bin_dir = _stub_bin(tmp_path)
    seen = tmp_path / "sinfo-stdout"
    sinfo = bin_dir / "sinfo"
    sinfo.write_text(sinfo.read_text().replace(
        "#!/usr/bin/env bash\n",
        f'#!/usr/bin/env bash\nreadlink /proc/$$/fd/1 >> {seen}\n', 1))
    scratch = tmp_path / "local-scratch"
    scratch.mkdir()
    env = _env(cid, bin_dir)
    env["TMPDIR"] = str(tmp_path / "nfs-tmpdir-not-used")
    env["UNITY_COLLECTOR_TMP"] = str(scratch)
    r = subprocess.run(["bash", str(COLLECTOR), "once"],
                       capture_output=True, text=True, env=env)
    assert r.returncode == 0, r.stderr
    outputs = seen.read_text().split()
    assert outputs and all(o.startswith(str(scratch) + "/unity-collector.") for o in outputs)
    assert list(scratch.iterdir()) == [], "the scratch directory is removed after the sample"


def test_once_succeeds_when_scratch_cleanup_fails(cid, tmp_path):
    bin_dir = _stub_bin(tmp_path)
    _failing_rm(bin_dir)
    env = _env(cid, bin_dir)
    env["UNITY_COLLECTOR_TMP"] = str(tmp_path)
    r = subprocess.run(["bash", str(COLLECTOR), "once"],
                       capture_output=True, text=True, env=env)
    assert r.returncode == 0, r.stderr
    assert "could not remove scratch" in r.stderr
    assert list((cid / "telemetry").glob("20*/resource_state.jsonl"))
    assert (cid / "last_sample_utc").exists()


def test_prune_continues_when_a_day_cannot_be_removed(cid, tmp_path):
    tel = cid / "telemetry"
    (tel / "2000-01-01").mkdir()
    (tel / "2000-01-01" / "resource_state.jsonl").write_text("{}\n")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    _failing_rm(bin_dir)
    r = subprocess.run(["bash", str(COLLECTOR), "prune"],
                       capture_output=True, text=True, env=_env(cid, bin_dir))
    assert r.returncode == 0, r.stderr
    assert "could not prune" in r.stderr


def test_prune_removes_days_older_than_retention(cid, tmp_path):
    tel = cid / "telemetry"
    (tel / "2020-01-01").mkdir()
    today = subprocess.run(["date", "-u", "+%F"], capture_output=True, text=True).stdout.strip()
    (tel / today).mkdir(exist_ok=True)
    env = dict(os.environ, UNITY_CID=str(cid), UNITY_COLLECTOR_RETENTION_DAYS="35")
    r = subprocess.run(["bash", str(COLLECTOR), "prune"],
                       capture_output=True, text=True, env=env)
    assert r.returncode == 0, r.stderr
    assert not (tel / "2020-01-01").exists(), "an aged-out day must be pruned"
    assert (tel / today).exists(), "today's day must survive"


def _days_ago(n):
    return subprocess.run(["date", "-u", "-d", f"{n} days ago", "+%F"],
                          capture_output=True, text=True).stdout.strip()


def test_prune_boundary_at_retention_days(cid):
    tel = cid / "telemetry"
    retention = 35
    d34, d35, d36 = _days_ago(34), _days_ago(35), _days_ago(36)
    for d in (d34, d35, d36):
        (tel / d).mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, UNITY_CID=str(cid),
              UNITY_COLLECTOR_RETENTION_DAYS=str(retention))
    r = subprocess.run(["bash", str(COLLECTOR), "prune"],
                       capture_output=True, text=True, env=env)
    assert r.returncode == 0, r.stderr
    assert (tel / d34).exists(), "34-days-old must survive"
    assert (tel / d35).exists(), "exactly-35-days-old (the cutoff) must survive"
    assert not (tel / d36).exists(), "36-days-old must be pruned"


def _date(*args):
    return subprocess.run(["date", "-u", *args],
                          capture_output=True, text=True).stdout.strip()


def test_window_first_run_defaults_to_now_minus_20min(cid, tmp_path):
    r = subprocess.run(["bash", str(COLLECTOR), "window"],
                       capture_output=True, text=True, env=_env(cid, _stub_bin(tmp_path)))
    assert r.returncode == 0, r.stderr
    assert r.stdout.strip() == "now-20minutes"


def test_window_uses_high_water_mark_with_5min_overlap(cid, tmp_path):
    hwm = _date("-d", "10 minutes ago", "+%Y-%m-%dT%H:%M:%SZ")
    (cid / "last_sample_utc").write_text(hwm + "\n")
    expected = _date("-d", f"{hwm} - 5 minutes", "+%Y-%m-%dT%H:%M:%S")
    r = subprocess.run(["bash", str(COLLECTOR), "window"],
                       capture_output=True, text=True, env=_env(cid, _stub_bin(tmp_path)))
    assert r.returncode == 0, r.stderr
    assert r.stdout.strip() == expected


def test_window_clamps_to_7_days_when_mark_is_ancient(cid, tmp_path):
    (cid / "last_sample_utc").write_text(
        _date("-d", "30 days ago", "+%Y-%m-%dT%H:%M:%SZ") + "\n")
    floor_day = _date("-d", "7 days ago", "+%Y-%m-%d")
    r = subprocess.run(["bash", str(COLLECTOR), "window"],
                       capture_output=True, text=True, env=_env(cid, _stub_bin(tmp_path)))
    assert r.returncode == 0, r.stderr
    assert r.stdout.strip().startswith(floor_day), "must clamp to now-7days"
    assert "clamp" in r.stderr.lower() or "7d" in r.stderr.lower(), \
        "an ancient mark must emit a warning to stderr"


def test_sample_records_high_water_mark_after_success(cid, tmp_path):
    bin_dir = _stub_bin(tmp_path)
    r = subprocess.run(["bash", str(COLLECTOR), "sample"],
                       capture_output=True, text=True, env=_env(cid, bin_dir))
    assert r.returncode == 0, r.stderr
    state = cid / "last_sample_utc"
    assert state.exists(), "a successful sample must persist the high-water mark"
    import re as _re
    assert _re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$", state.read_text().strip())


def test_collector_no_longer_hardcodes_fixed_20min_sacct_window():
    text = COLLECTOR.read_text()
    assert "-S now-20minutes -E now -X -P" not in text
    assert "last_sample_utc" in text


def test_catchup_buckets_jobs_into_their_submit_day_dir(cid, tmp_path):
    bin_dir = _stub_bin(tmp_path)
    r = subprocess.run(["bash", str(COLLECTOR), "catchup", "2026-07-20T00:00:00"],
                       capture_output=True, text=True, env=_env(cid, bin_dir))
    assert r.returncode == 0, r.stderr
    submit_day = cid / "telemetry" / "2026-07-22" / "task_runs.jsonl"
    assert submit_day.exists(), "catchup must file a job under its submit-derived day"
    rec = json.loads(submit_day.read_text().splitlines()[0])
    assert rec["job_id"] == "62009039"
    today = subprocess.run(["date", "-u", "+%F"], capture_output=True, text=True).stdout.strip()
    assert not (cid / "telemetry" / today / "task_runs.jsonl").exists(), \
        "a historical job must not be misfiled under today's day-dir"


def test_catchup_does_not_touch_high_water_mark(cid, tmp_path):
    bin_dir = _stub_bin(tmp_path)
    (cid / "last_sample_utc").write_text("2026-07-24T02:00:00Z\n")
    r = subprocess.run(["bash", str(COLLECTOR), "catchup", "now-3days"],
                       capture_output=True, text=True, env=_env(cid, bin_dir))
    assert r.returncode == 0, r.stderr
    assert (cid / "last_sample_utc").read_text().strip() == "2026-07-24T02:00:00Z", \
        "catchup must not advance the sampler's high-water mark"


def test_catchup_requires_a_start_argument(cid, tmp_path):
    r = subprocess.run(["bash", str(COLLECTOR), "catchup"],
                       capture_output=True, text=True, env=_env(cid, _stub_bin(tmp_path)))
    assert r.returncode != 0
    assert "usage" in (r.stdout + r.stderr).lower()


def test_catchup_exits_cleanly_when_lock_held(cid, tmp_path):
    bin_dir = _stub_bin(tmp_path)
    lock = open(cid / "collector.lock", "w")
    fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
    try:
        r = subprocess.run(["bash", str(COLLECTOR), "catchup", "now-1days"],
                           capture_output=True, text=True, env=_env(cid, bin_dir))
        assert r.returncode == 0
        assert "already running" in (r.stdout + r.stderr).lower()
        assert not list((cid / "telemetry").glob("20*/task_runs.jsonl")), \
            "catchup must not write while another holds the lock (I1)"
    finally:
        fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
        lock.close()


def test_collector_dispatches_catchup_via_parser():
    text = COLLECTOR.read_text()
    assert "catchup)" in text
    assert "collector_parse.py" in text


def test_collector_has_path_and_pager_fix():
    text = COLLECTOR.read_text()
    assert "/modules/user-resources/bin" in text
    assert "PAGER=NONE" in text


def test_collector_wraps_commands_in_timeout_and_nice():
    text = COLLECTOR.read_text()
    assert "timeout" in text
    assert "nice" in text


def test_collector_is_singleton_guarded():
    text = COLLECTOR.read_text()
    assert "flock" in text
    assert "collector.lock" in text
    session_text = (REPO_ROOT / "controller" / "cluster_session.py").read_text()
    assert "tmux has-session" in session_text


def test_collector_sources_real_freemem_and_gresused_for_nodes():
    text = COLLECTOR.read_text()
    assert "FreeMem" in text
    assert "GresUsed" in text
    assert '$4 "|" $4' not in text
    assert '$5 "|" $5' not in text


def test_collector_prunes_at_35_days_by_default():
    text = COLLECTOR.read_text()
    assert "UNITY_COLLECTOR_RETENTION_DAYS" in text
    assert "35" in text


def test_collector_writes_cluster_telemetry_path_and_pipes_through_parser():
    text = COLLECTOR.read_text()
    assert "telemetry" in text
    assert "collector_parse.py" in text


def test_collector_dispatches_all_four_modes():
    text = COLLECTOR.read_text()
    for mode in ("loop", "once", "sample", "prune"):
        assert mode in text


def test_no_personal_ids_in_collector():
    text = COLLECTOR.read_text()
    banned = ("pi_taqi" + "_umass_edu", "ahmal" + "ik", "autores" + "earch")
    for token in banned:
        assert token not in text


def test_real_gpu_usage_layout_survives_the_pending_enrichment(cid, tmp_path):
    """The real wrapper reports pending PER GPU TYPE itself. squeue-derived
    enrichment must fill that gap, never overwrite the authoritative reading —
    and both entries on a wrapper line must reach the store."""
    bin_dir = _stub_bin(tmp_path)
    (bin_dir / "unity-slurm-gpu-usage").write_text(
        '#!/usr/bin/env bash\n'
        'echo " h100         [##################] 8/8          1         80        9.0     "\n'
        'echo " a100         [###############   ] 148/157       12        80        8.0     "\n'
        'echo "18 nodes are inacessible and are not counted in the above numbers."\n')
    (bin_dir / "unity-slurm-gpu-usage").chmod(0o755)
    (bin_dir / "squeue").write_text(
        '#!/usr/bin/env bash\necho "gpu|Priority|gpu:a100:1"\n')
    (bin_dir / "squeue").chmod(0o755)

    r = subprocess.run(["bash", str(COLLECTOR), "sample"],
                       capture_output=True, text=True, env=_env(cid, bin_dir))
    assert r.returncode == 0, r.stderr
    day = next(iter((cid / "telemetry").glob("20*/resource_state.jsonl")))
    gpus = {rec["resource_id"]: rec
            for rec in (json.loads(l) for l in day.read_text().splitlines())
            if rec["kind"] == "gpu_type"}
    assert set(gpus) == {"h100", "a100"}
    assert gpus["a100"]["alloc"] == 148 and gpus["a100"]["total"] == 157
    assert gpus["a100"]["pending"] == 12, "wrapper's own pending must not be clobbered"
    assert gpus["a100"]["vram_gb"] == 80
    assert gpus["h100"]["compute_capability"] == 9.0


def test_gpu_types_emitted_from_node_gres_when_the_wrapper_is_silent(cid, tmp_path):
    """Deployed failure mode: unity-slurm-gpu-usage produced nothing, so the
    day's resource_state.jsonl held zero gpu_type records."""
    bin_dir = _stub_bin(tmp_path)
    (bin_dir / "unity-slurm-gpu-usage").write_text('#!/usr/bin/env bash\nexit 1\n')
    (bin_dir / "unity-slurm-gpu-usage").chmod(0o755)

    r = subprocess.run(["bash", str(COLLECTOR), "sample"],
                       capture_output=True, text=True, env=_env(cid, bin_dir))
    assert r.returncode == 0, r.stderr
    day = next(iter((cid / "telemetry").glob("20*/resource_state.jsonl")))
    gpus = [rec for rec in (json.loads(l) for l in day.read_text().splitlines())
            if rec["kind"] == "gpu_type"]
    assert [g["resource_id"] for g in gpus] == ["a100"]
    assert gpus[0]["alloc"] == 3 and gpus[0]["total"] == 4
    assert gpus[0]["source"] == "node_gres"


def _failing_sacct(bin_dir):
    """Overwrite the sacct stub with one that fails like a throttled slurmdbd."""
    p = bin_dir / "sacct"
    p.write_text('#!/usr/bin/env bash\n'
                 'echo "sacct: error: slurm_persist_conn_open: Connection refused" >&2\n'
                 'exit 1\n')
    p.chmod(0o755)


def test_sample_keeps_high_water_mark_when_sacct_fails(cid, tmp_path):
    bin_dir = _stub_bin(tmp_path)
    r = subprocess.run(["bash", str(COLLECTOR), "sample"],
                       capture_output=True, text=True, env=_env(cid, bin_dir))
    assert r.returncode == 0, r.stderr
    mark = (cid / "last_sample_utc").read_text().strip()
    assert mark

    _failing_sacct(bin_dir)
    r2 = subprocess.run(["bash", str(COLLECTOR), "sample"],
                        capture_output=True, text=True, env=_env(cid, bin_dir))
    assert r2.returncode == 0, r2.stderr
    assert "sacct failed" in r2.stderr
    assert (cid / "last_sample_utc").read_text().strip() == mark, \
        "a failed sacct must not advance the high-water mark"


def test_catchup_fails_loudly_when_sacct_fails(cid, tmp_path):
    bin_dir = _stub_bin(tmp_path)
    _failing_sacct(bin_dir)
    r = subprocess.run(["bash", str(COLLECTOR), "catchup", "2026-07-01T00:00:00"],
                       capture_output=True, text=True, env=_env(cid, bin_dir))
    assert r.returncode == 3, f"rc={r.returncode}; stderr={r.stderr}"
    assert "sacct failed" in r.stderr
    assert not list((cid / "telemetry").glob("20*/task_runs.jsonl")), \
        "a failed catchup must write nothing"


def test_a_reading_sinfo_cannot_give_is_unknown_and_a_node_without_gres_has_no_idle_gpu(cid, tmp_path):
    bin_dir = _stub_bin(tmp_path)
    (bin_dir / "sinfo").write_text(
        '#!/usr/bin/env bash\n'
        'if [[ "$*" == *"GresUsed"* ]]; then\n'
        '  row="%-24s%-20s%-10s%-24s%-12s%-12s%-60s%-60s\\n"\n'
        '  printf "$row" gpu013 gpu mix 48/16/0/64 515000 N/A gpu:a100:4 gpu:a1\n'
        '  printf "$row" cpu001 cpu idle 0/64/0/64 256000 1000 "(null)" "(null)"\n'
        'fi\n')

    r = subprocess.run(["bash", str(COLLECTOR), "sample"],
                       capture_output=True, text=True, env=_env(cid, bin_dir))
    assert r.returncode == 0, r.stderr
    day = next(iter((cid / "telemetry").glob("20*/resource_state.jsonl")))
    nodes = {rec["resource_id"]: rec for rec in map(json.loads, day.read_text().splitlines())
             if rec["kind"] == "node"}
    assert nodes["gpu013"]["mem_mb_free"] is None and nodes["gpu013"]["gpus_idle"] is None
    assert nodes["cpu001"]["gpus_idle"] == 0
