import json
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from subprocess import CompletedProcess
from urllib.parse import urlencode

import pytest

from controller import campaign_store, hardware_class, unity_usage_email, usage
from controller.http import handle, parse_raw


def _attempt(project, campaign, attempt, job_id, now, gpu_count=1, gpu=None):
    task = {"argv": ["train", "--batch-size", "8"], "model_class": "fixture-gpu",
            "resources": {"gpu_count": gpu_count, **(gpu or {"expected_gpu_memory_mb": 49152}),
                          "memory_mb": 32768, "walltime_seconds": 28800}}
    spec = {"bundle": {"path": project}, "bundle_manifest": {"sha256": "digest"},
            "backend": {"ssh_host": "unity", "account": "example"}}
    with campaign_store._write() as con:
        con.execute("INSERT OR IGNORE INTO campaigns(id,spec,request_hash,state,created_at) VALUES (?,?,?,?,?)",
                    (campaign, json.dumps(spec), "digest", "completed", now))
        con.execute("INSERT OR IGNORE INTO tasks(campaign_id,task_id,spec,state) VALUES (?,?,?,?)",
                    (campaign, "train", json.dumps(task), "completed"))
        con.execute("""INSERT INTO attempts(campaign_id,task_id,attempt,job_name,job_id,state,created_at)
                       VALUES (?,?,?,?,?,?,?)""",
                    (campaign, "train", attempt, "batch-" + job_id, job_id, "completed", now))


def _accounting(job_id, now, suffix="", **updates):
    record = dict.fromkeys(usage._FIELDS, "")
    record.update({"JobIDRaw": job_id + suffix, "JobName%100": "batch-" + job_id,
                   "Account": "example", "State": "COMPLETED", "Partition": "gpu", "QOS": "normal",
                   "Submit": now, "Start": now, "End": now, "ElapsedRaw": "2304", "TimelimitRaw": "480",
                   "ReqTRES%512": "mem=32G", "AllocTRES%512": "gres/gpu=1", **updates})
    return "|".join(record.values())


def test_project_usage_reads_attempts_from_one_project_and_attaches_only_matching_steps(tmp_data_dir, monkeypatch):
    now = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
    project = "/projects/one space"
    _attempt(project, "first", 1, "100", now)
    _attempt(project, "first", 2, "101", now)
    _attempt("/projects/two", "other", 1, "200", now)
    calls = []

    def live(_adapter, command, *, timeout):
        calls.append(command)
        return CompletedProcess("", 0, "\n".join([
            _accounting("100", now),
            _accounting("100", now, ".batch", MaxRSS="16G",
                        **{"TRESUsageInMax%1024": "gres/gpumem=43930M,gres/gpuutil=89"}),
            _accounting("100", now, ".extern", MaxRSS="123G"),
            _accounting("101", now, Account="other"),
            _accounting("101", now, ".batch", MaxRSS="19G"),
        ]), "")

    monkeypatch.setattr(usage.SlurmAdapter, "command", live)
    base = campaign_store.root("first") / "results" / "train"
    evidence = base / hardware_class.hardware_evidence(1)
    evidence.parent.mkdir(parents=True)
    evidence.write_text(json.dumps({"verified": True, "job_id": "100",
                                    "gpus": [{"uuid": "GPU-example", "memory_mb": 49152}]}))
    (base / hardware_class.gpu_samples(1)).write_text(
        "timestamp, index, uuid, utilization.gpu [%], memory.used [MiB], power.draw [W]\n"
        "sample1, 0, GPU-example, 10 %, 3900 MiB, 90 W\n"
        "sample2, 0, GPU-example, 90 %, 4200 MiB, 90 W\n"
        "sample2, 1, GPU-other, 100 %, 9999 MiB, 90 W\n"
    )
    route = "/api/v1/usage/projects?" + urlencode({"project_path": project})
    response = handle(parse_raw("GET", route))
    assert response.status == 200
    data = json.loads(response.body)
    assert "--jobs=100,101 " in calls[0]
    older, newer = sorted(data["jobs"], key=lambda job: job["attempt"])
    assert older["metrics"]["runtime_seconds"]["used_pct"] == 8.0
    assert older["metrics"]["ram_step_peak_mib"]["used_pct"] == 50.0
    assert older["metrics"]["single_gpu_vram_step_peak_mib"]["used_pct"] == 89.38
    device, = older["gpu_device_samples"]
    assert (device["vram_peak_mib"], device["compute_sample_mean_pct"], device["compute_samples"]) == (4200, 50, 2)
    assert older["feedback"] and older["source_sha256"] == "digest"
    assert newer["accounting"] == "identity_mismatch"
    assert newer["metrics"]["ram_step_peak_mib"]["used"] is None
    assert data["page_summary"]["metrics"]["runtime_seconds"]["measured_jobs"] == 1
    page = json.loads(handle(parse_raw("GET", route + "&limit=1")).body)
    assert page["next_offset"] == 1


def test_multi_gpu_high_water_can_exceed_100_without_becoming_a_percentage(tmp_data_dir, monkeypatch):
    now = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
    project = "/projects/multi"
    _attempt(project, "multi", 1, "100", now, gpu_count=4)
    step = _accounting("100", now, ".batch", **{"TRESUsageInMax%1024": "gres/gpuutil=375,gres/gpumem=25278M"})
    monkeypatch.setattr(usage.SlurmAdapter, "command", lambda *_a, **_kw:
                        CompletedProcess("", 0, _accounting("100", now) + "\n" + step, ""))
    job, = usage.report(project)["jobs"]
    assert job["step_gpu_compute_high_water"] == 375
    assert job["metrics"]["single_gpu_vram_step_peak_mib"] is None


@pytest.mark.parametrize("attested, used_pct", [(True, 50.0), (False, None)])
def test_usage_of_a_task_with_gpu_options_takes_the_vram_size_from_the_attested_gpu(
        tmp_data_dir, monkeypatch, attested, used_pct):
    now = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
    project = "/projects/options"
    _attempt(project, "options", 1, "100", now, gpu={"gpu_options": [
        {"gpu_type": "a40", "expected_gpu_name": "NVIDIA A40", "expected_gpu_memory_mb": 46068, "feature": "a40"},
        {"gpu_type": "a100", "expected_gpu_name": "NVIDIA A100", "expected_gpu_memory_mb": 81920, "feature": "a100"}]})
    if attested:
        base = campaign_store.root("options") / "results" / "train"
        evidence = base / hardware_class.hardware_evidence(1)
        evidence.parent.mkdir(parents=True)
        evidence.write_text(json.dumps({"verified": True, "job_id": "100",
                                        "gpus": [{"uuid": "GPU-example", "memory_mb": 81920}]}))
        (base / hardware_class.gpu_samples(1)).write_text(
            "timestamp, index, uuid, utilization.gpu [%], memory.used [MiB], power.draw [W]\n")
    step = _accounting("100", now, ".batch", **{"TRESUsageInMax%1024": "gres/gpumem=40960M"})
    monkeypatch.setattr(usage.SlurmAdapter, "command", lambda *_a, **_kw:
                        CompletedProcess("", 0, _accounting("100", now) + "\n" + step, ""))
    job, = usage.report(project)["jobs"]
    vram = job["metrics"]["single_gpu_vram_step_peak_mib"]
    assert (vram["used"], vram["used_pct"]) == (40960, used_pct)


@pytest.mark.parametrize("html", [False, True])
def test_unity_report_email_preserves_reported_rounding(html):
    message = EmailMessage()
    message["From"] = unity_usage_email.SENDER
    message["Subject"] = unity_usage_email.SUBJECT
    message["Date"] = "Sat, 21 Nov 2026 13:00:00 -0500"
    intro = "Over the last 14 days, you had 2 jobs which used Unity GPUs."
    rows = [("GPU VRAM (GiB)", "48.0", "42.9 (89.4%)"),
            ("RAM (GiB)", "32.0", "16.2 (50.5%)"),
            ("Time (hrs)", "8.0", "0.6 (8.0%)")]
    if html:
        table = "".join("<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>" for row in rows)
        message.set_content(f"<p>{intro}</p><table>{table}</table>", subtype="html")
    else:
        message.set_content(intro + "\n" + "\n".join("\t".join(r) for r in rows))
    report = unity_usage_email.parse(message.as_bytes())
    assert report["window_days"] == 14 and report["gpu_jobs"] == 2
    assert report["metrics"]["ram_gib"] == {"requested": 32, "used": 16.2, "used_pct": 50.5}
    assert report["metrics"]["runtime_hours"]["used_pct"] == 8.0
    assert report["metrics"]["gpu_vram_gib"]["used_pct"] == 89.4


def test_unity_report_fetches_only_latest_message_read_only(tmp_path, monkeypatch):
    password = tmp_path / "credential"
    password.write_text("test-credential\n")
    for key, value in {"HOST": "imap.example.org", "USER": "example", "PASSWORD_FILE": str(password)}.items():
        monkeypatch.setenv("UNITY_USAGE_IMAP_" + key, value)

    class Mailbox:
        def __init__(self, host, **kwargs):
            assert host == "imap.example.org" and kwargs["ssl_context"].check_hostname

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def login(self, user, password):
            assert (user, password) == ("example", "test-credential")

        def select(self, folder, *, readonly):
            assert folder == "INBOX" and readonly
            return "OK", []

        def uid(self, command, *args):
            if command == "SEARCH":
                assert args == (None, "FROM", unity_usage_email.SENDER, "SUBJECT", f'"{unity_usage_email.SUBJECT}"')
                return "OK", [b"9 10"]
            assert command == "FETCH" and args[0] == b"10" and args[1].startswith("(BODY.PEEK[]")
            return "OK", [(b"header", b"mail")]

    monkeypatch.setattr(unity_usage_email.imaplib, "IMAP4_SSL", Mailbox)
    monkeypatch.setattr(unity_usage_email, "parse", lambda raw: {"gpu_jobs": 2} if raw == b"mail" else None)
    response = handle(parse_raw("GET", "/api/v1/usage/unity-report"))
    assert json.loads(response.body) == {"status": "available", "report": {"gpu_jobs": 2}}
