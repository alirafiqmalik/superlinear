"""Slurm protocol for portable campaigns over Cluster access. No caller-side run.sh or registry.

Every remote command is bounded. Submission receipts are written under a
remote flock; a missing receipt after an SSH failure is an uncertain outcome.
A start marker decides whether the job of an uncertain attempt can still do work.
"""

from __future__ import annotations

import hashlib
import json
import re
import shlex
import subprocess
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from pathlib import Path

from controller import allocation, bundle_storage, campaign_store as store, catalog, cluster_access, gpu_idle, hardware_class, managed_assets, managed_storage, storage_placement
from controller.campaign_contract import CampaignError


MAIL_TYPES = "END,FAIL,TIME_LIMIT,REQUEUE"

# NFS can rename an unlinked, still-open upload to .nfs* until the last
# handle closes. Keep its parent writable until that name is gone. Once
# published, the snapshot is immutable and would block scratch release.
_WAIT_FOR_UNLINK = """\
retries=50
while :; do
    set -- "${HPC_STAGE_DIR}"/.nfs*
    if ! test -e "$1" && ! test -L "$1"; then break; fi
    if test "$retries" -eq 0; then
        echo 'source upload still open on NFS, retry staging' >&2
        exit 1
    fi
    sleep 0.1
    retries=$((retries - 1))
done"""


def remote_root(settings, campaign):
    return settings["remote_root"].rstrip("/") + "/campaigns/" + campaign["id"]


def _source_fence(root, digest):
    return root.rstrip("/") + "/source-cache/locks/" + digest + ".lock"


def _asset_fence(root, asset):
    return root.rstrip("/") + "/asset-cache/locks/" + asset["sha256"] + ".lock"


def stage_fences(campaign):
    """The remote lock files that the writers of stage() hold: the source snapshot and each scratch
    asset that was not in the cache at acceptance."""
    spec, backend = campaign["spec"], campaign["spec"]["backend"]
    return [_source_fence(backend["remote_root"], spec["bundle_manifest"]["sha256"]),
            *dict.fromkeys(_asset_fence(backend["remote_root"], asset) for asset in backend.get("assets", [])
                           if "unity_root" not in asset and not asset.get("cache_hit"))]


def output_dir(settings, campaign, task):
    return remote_root(settings, campaign) + "/outputs/" + task["task_id"]


def start_marker(base, job_name):
    """One symbolic link for each attempt. The job creates it as "started", or the controller as "withdrawn".
    The file system lets only the first one win, so a withdrawn attempt never does any work."""
    return shlex.quote(base + "/receipts/" + job_name + ".start")


def start_guard(marker):
    return (f'ln -sT started {marker} 2>/dev/null || test "$(readlink {marker})" = started'
            " || { echo 'The controller withdrew this attempt, or its start marker cannot be read.' >&2; exit 1; }")


def script(settings, campaign, task, placement):
    spec, resources = task["spec"], task["spec"]["resources"]
    base = remote_root(settings, campaign)
    output = output_dir(settings, campaign, task)
    walltime = resources["walltime_seconds"]
    headers = {"job-name": task["job_name"], "account": settings["account"], "partition": ",".join(placement["selected_partitions"]),
               "time": f"{walltime // 86400}-{walltime // 3600 % 24:02}:{walltime // 60 % 60:02}:{walltime % 60:02}", "nodes": "1", "cpus-per-task": str(resources["cpus"]),
               "mem": str(resources["memory_mb"]) + "M", "output": base + "/logs/" + task["job_name"] + ".out", "error": base + "/logs/" + task["job_name"] + ".err",
               "qos": placement["qos"], "no-requeue": None}
    if settings.get("mail_user"):
        headers["mail-user"] = settings["mail_user"]
        headers["mail-type"] = MAIL_TYPES
    if resources["gpu_count"]:
        # Some Unity devices appear in GRES but are absent from the submit
        # plugin's typed-name allowlist. The validated exact feature, catalog
        # GPU type, and in-job device attestation retain the hardware lock.
        options = resources.get("gpu_options")
        typed = "" if options or resources.get("gpu_request_by_constraint") else f"{resources['gpu_type']}:"
        headers["gres"] = f"gpu:{typed}{resources['gpu_count']}"
    headers.update({key: resources[key] for key in ("constraint", "nodelist") if resources.get(key)})
    if resources["gpu_count"] and options and options[0]["feature"]:
        models = "(" + "|".join(option["feature"] for option in options) + ")"
        headers["constraint"] = "&".join(filter(None, [resources.get("constraint"), models]))
    backend = campaign.get("spec", {}).get("backend", {})
    guard = managed_storage.job_guard(backend, ((walltime + 59) // 60) * 60)
    managed = bool(guard)
    if managed:
        headers["export"] = "NIL"
    lines = ["#!/bin/bash" if managed else "#!/usr/bin/env bash", *(f"#SBATCH --{k}" + (f"={v}" if v is not None else "") for k, v in headers.items()), "set -euo pipefail", "umask 077",
             start_guard(start_marker(base, task["job_name"]))]
    if guard:
        # NIL also removes PATH. The shell then has a default PATH that programs do not get,
        # and apptainer --nv needs it to put nvidia-smi in the container.
        lines.extend(["export PATH", guard])
    env = {**({} if managed else spec["env"]), "HPC_TASK_ID": task["task_id"], "HPC_OUTPUT_DIR": output, "HPC_ATTEMPT": str(task["attempt"]),
           "HPC_CAMPAIGN_ID": campaign["id"], "HPC_HARDWARE_PROFILE_ID": spec.get("model_class", "cpu"),
           "HPC_EXPECT_GPU_NAME": resources.get("expected_gpu_name", ""), "HPC_EXPECT_GPU_MEMORY_MB": str(resources.get("expected_gpu_memory_mb", ""))}
    pool = base + "/pool" if campaign.get("spec", {}).get("work_pool") else None
    if pool:
        env["HPC_POOL_DIR"] = pool
        lines.append(shlex.join(["mkdir", "-p", "--", pool]))
    if managed:
        assets = backend.get("assets", [])
        lines.extend(managed_assets.job_checks(assets))
        runtime, scratch_env = managed_assets.launch_environment(base, task, assets, settings["remote_root"])
        directories = sorted({value for key, value in scratch_env.items() if not key.startswith("HPC_ASSET_")})
        lines.append(shlex.join(["mkdir", "-p", "--", *directories]))
        env.update(scratch_env)
    lines.extend(f"export {key}={shlex.quote(value)}" for key, value in env.items())
    lines.extend(["cd " + shlex.quote(base + "/source"), "mkdir -p " + shlex.quote(output), "python3 - " + shlex.quote(json.dumps(resources)) + " <<'HPC_PREFLIGHT'", hardware_class.ATTESTATION_PROGRAM, "HPC_PREFLIGHT"])
    limit = settings.get("gpu_idle_limit_seconds", gpu_idle.DEFAULT_LIMIT_SECONDS) if resources["gpu_count"] else 0
    if resources["gpu_count"] and (limit or settings.get("sample_gpu_metrics", True)):
        hardware = output + "/" + hardware_class.hardware_evidence(task["attempt"])
        lines.append("HPC_GPU_IDS=$(python3 -c " + shlex.quote("import json,sys;print(','.join(g['uuid'] for g in json.load(open(sys.argv[1]))['gpus']))") + " " + shlex.quote(hardware) + ")")
        cleanup = 'kill "${HPC_SAMPLE_PID}" 2>/dev/null || true'
        if settings.get("sample_gpu_metrics", True):
            metrics = shlex.quote(output + "/" + hardware_class.gpu_samples(task["attempt"]))
        else:
            lines.append("HPC_GPU_CSV=$(mktemp)")
            metrics = '"${HPC_GPU_CSV}"'
            cleanup += '; rm -f -- "${HPC_GPU_CSV}"'
        if limit:
            lines.append(": >" + metrics)
        lines.extend(['nvidia-smi --id="${HPC_GPU_IDS}" --query-gpu=timestamp,index,uuid,utilization.gpu,memory.used,power.draw --format=csv --loop=30 >' + metrics + ' 2>/dev/null &',
                      "HPC_SAMPLE_PID=$!", f"trap '{cleanup}' EXIT"])
    argv = [a.replace("{output_dir}", output).replace("{task_id}", task["task_id"]) for a in spec["argv"]]
    if managed:
        if spec.get("container"):
            # Preserve Slurm's device visibility inside Apptainer's clean environment.
            lines.append('if [[ -v CUDA_VISIBLE_DEVICES ]]; then export APPTAINERENV_CUDA_VISIBLE_DEVICES="$CUDA_VISIBLE_DEVICES"; fi')
            argv = managed_assets.container_argv(
                argv, {**spec["env"], **env}, assets, settings["remote_root"],
                base + "/source", output, runtime, spec["container"], resources["gpu_count"], [pool] if pool else (),
            )
        elif spec["env"]:
            argv = ["env", "--", *(f"{key}={value}" for key, value in spec["env"].items()), *argv]
    if limit:
        guard = Path(gpu_idle.__file__).read_text()
        marker = output + "/" + gpu_idle.evidence(task["attempt"])
        lines.append("python3 -c " + shlex.quote(guard) + f' {limit} "${{HPC_GPU_IDS}}" {metrics} ' + shlex.join([marker, *argv]))
    else:
        lines.append(shlex.join(argv))
    return "\n".join(lines) + "\n"


UNPROVEN = {
    "busy": "the submission command still runs on Unity",
    "started": "the job started, and Slurm does not show it yet",
    "unguarded": "a controller before 0.33.0 submitted this attempt, so a late job could still do its work; look for its job name in Slurm",
    "slurm": "Slurm shows a job for this attempt",
    "unread": "the scheduler observation failed",
}


_SUBMIT_RETRY = r"\b(QOS|Assoc)[[:alnum:]_]*Submit[[:alnum:]_]*Limit\b|Unable to contact slurm controller \(connect failure\)"
_SUBMIT_INTERRUPTED = r"timed out|zero bytes|connection reset|\b(send|receive|shutdown) failure"
_SUBMIT_OUTCOMES = {"HPC_SUBMISSION_WAITING": "waiting", "HPC_SUBMISSION_REJECTED": "rejected"}
# The bare packet errors can also occur after login. Require the banner diagnostic.
_SSH_CONNECT_ERROR = re.compile(
    r"ssh: Could not resolve hostname .+: .+"
    r"|ssh: connect to host .+ port [0-9]+: .+(?:\r?\nssh: connect to host .+ port [0-9]+: .+)*"
    r"|kex_exchange_identification: .+(?:\r?\nConnection (?:closed|reset) by .+ port [0-9]+)?"
    r"|Connection timed out during banner exchange(?:\r?\nConnection to .+ port [0-9]+ timed out)?"
)


def _observation_command(created_at, job_names):
    names = shlex.quote(",".join(job_names))
    created = datetime.fromisoformat(created_at.replace("Z", "+00:00"))
    start = (created.astimezone(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S")
    return ("set -e; printf 'QUEUE\\n'; timeout 20 squeue -h --name=" + names + " -o '%i|%j|%T|%R|%N|%S';"
            " printf 'ACCOUNTING\\n'; timeout 30 sacct -u $(whoami) --name=" + names + " -S " + shlex.quote(start)
            + " -E now -P -n -o JobIDRaw,JobName%100,State,ExitCode,NodeList,ElapsedRaw,Submit,Start,End,AllocTRES,MaxRSS,TotalCPU,TRESUsageInMax")


class SlurmAdapter:
    """The Slurm protocol over one Cluster access transport: stage, submit, observe, collect, cancel, probe."""

    def __init__(self, settings, transport=None):
        self.settings = settings
        self.transport = transport if transport is not None else cluster_access.Ssh(
            settings["ssh_host"], settings.get("ssh_identity", ""), settings.get("manual_login"))

    def command(self, command, timeout=90, input=None):
        return self.transport.run("export PAGER=NONE TZ=UTC LC_ALL=C; " + command, timeout=timeout, input=input)

    def transfer(self, source, remote, pull=False, include=None, *, size_bytes=None):
        options = {} if size_bytes is None else {"timeout": cluster_access.transfer_timeout(size_bytes)}
        result = self.transport.transfer(source, remote, pull=pull, include=include or (), **options)
        if result.returncode:
            raise RuntimeError("artifact transfer failed: " + result.stderr[-1500:])

    def stage(self, campaign):
        base = remote_root(self.settings, campaign)
        backend = campaign.get("spec", {}).get("backend", {})
        guard = managed_storage.job_guard(backend, 0)
        anchor = self.settings.get("quota_anchor")
        check_root, quota = guard + "\n" if guard else "", ""
        if anchor:
            quota = storage_placement.quota_probe(
                anchor, self.settings["remote_root"], "scratch" if guard else None,
            ) + " >/dev/null; "
        manifest_sha = campaign.get("spec", {}).get("bundle_manifest", {}).get("sha256", "")
        if not re.fullmatch(r"[a-f0-9]{64}", manifest_sha):
            raise RuntimeError("source cache requires the frozen bundle manifest digest")
        cache_parent = self.settings["remote_root"].rstrip("/") + "/source-cache"
        cache = cache_parent + "/" + manifest_sha
        cache_source = cache + "/source"
        legacy_archive = store.root(campaign["id"]) / "bundle.tar.gz"
        reference = store.bundle_reference(campaign["id"])
        if reference is None:
            with legacy_archive.open("rb") as stream:
                legacy_sha = hashlib.file_digest(stream, "sha256").hexdigest()
        else:
            if reference["digest"] != manifest_sha:
                raise RuntimeError("campaign bundle reference differs from its declaration")
            legacy_sha = reference["legacy_archive_sha"] or ""
        if guard:
            scratch = backend["managed_storage"]["scratch"]
            assets = backend.get("assets", [])
            managed_assets.require_unity(self.command, assets)
            local = [asset for asset in assets if "unity_root" not in asset]
            reused = managed_assets.stage(
                self, self.settings["remote_root"], local, check_root, quota=quota, scratch_host=self.settings["ssh_host"],
                reserve_missing=lambda asset: managed_storage.reserve_asset_replacement(
                    campaign["id"], scratch, asset, _asset_fence(self.settings["remote_root"], asset), self.command))
        quote = shlex.quote
        link, cached, source, marker = quote(base + "/source"), quote(cache), quote(cache_source), quote(cache + "/.controller-source-manifest-sha256")
        legacy_marker, manifest_word, legacy_word = quote(base + "/source/.bundle-sha256"), quote(manifest_sha), quote(legacy_sha)
        checks = (("-d", cached), ("-d", source), ("-f", marker))
        intact = " && ".join(f"test {kind} {path} && ! test -L {path}" for kind, path in checks) + f" && test \"$(cat {marker})\" = {manifest_word}"
        damaged = " || ".join(f"! test {kind} {path} || test -L {path}" for kind, path in checks) + f" || test \"$(cat {marker})\" != {manifest_word}"
        publish = "\n".join(["HPC_SOURCE_LINK=" + quote(base + "/.source-link-") + "$$", "ln -s " + source + " \"${HPC_SOURCE_LINK}\"", "mv -T \"${HPC_SOURCE_LINK}\" " + link])
        ready = "\n".join([
            f"if test -e {link} || test -L {link}; then",
            f"  if test -L {link} && test \"$(readlink {link})\" = {source} && {intact}; then touch -c {cached}; echo HPC_SOURCE_CACHE_HIT; exit 0; fi",
            f"  if test -n {legacy_word} && ! test -L {link} && test -f {legacy_marker} && ! test -L {legacy_marker} && test \"$(cat {legacy_marker})\" = {legacy_word}; then echo HPC_SOURCE_LEGACY_READY; exit 0; fi",
            "  echo 'existing campaign source differs from its frozen snapshot; preserved' >&2; exit 1",
            "fi",
            f"if test -e {cached} || test -L {cached}; then",
            f"  if {damaged}; then echo 'source cache marker differs from the frozen manifest; preserved' >&2; exit 1; fi",
            f"  touch -c {cached}",
            publish,
            "  echo HPC_SOURCE_CACHE_HIT; exit 0",
            "fi",
        ])
        locked = "exec 9>" + quote(_source_fence(self.settings["remote_root"], manifest_sha)) + "; flock 9;\n"
        directories = [base + "/" + name for name in ("jobs", "logs", "receipts", "outputs")]
        directories += [cache_parent, cache_parent + "/locks"]
        initial = "set -e; umask 077; " + check_root + quota + "mkdir -p " + " ".join(quote(path) for path in directories)
        result = self.command(initial + ";\n" + locked + ready + "\necho HPC_SOURCE_NEEDS_UPLOAD", timeout=600)
        if result.returncode:
            raise RuntimeError("remote source cache readiness failed: " + result.stderr[-1500:])
        lines = result.stdout.splitlines()
        if "HPC_SOURCE_NEEDS_UPLOAD" in lines:
            local = (bundle_storage.staging_archive(store.bundle_files(manifest_sha))
                     if reference else nullcontext(legacy_archive))
            with local as archive:
                if reference:
                    with archive.open("rb") as stream:
                        sha_word = quote(hashlib.file_digest(stream, "sha256").hexdigest())
                else:
                    sha_word = legacy_word
                extract = "\n".join([
                    "set -e; umask 077; " + check_root + locked + quota + ready,
                    "HPC_STAGE_DIR=$(mktemp -d " + quote(cache_parent + "/.stage-" + manifest_sha + ".XXXXXX") + ")",
                    # NFS reports a directory as not empty for a moment after its files are gone. Try again,
                    # and keep that noise out of the error, which must show why the staging failed.
                    "trap 'chmod -R u+w -- \"${HPC_STAGE_DIR}\" || true; for HPC_TRY in 1 2 3 4 5; do"
                    " rm -rf -- \"${HPC_STAGE_DIR}\" 2>/dev/null && break; sleep 1; done' EXIT",
                    "trap 'exit 129' HUP", "trap 'exit 130' INT", "trap 'exit 143' TERM",
                    'HPC_ARCHIVE="${HPC_STAGE_DIR}/bundle.tar.gz"', 'cat >"${HPC_ARCHIVE}"',
                    "printf '%s  %s\\n' " + sha_word + ' "${HPC_ARCHIVE}" | sha256sum -c -',
                    'mkdir "${HPC_STAGE_DIR}/source"', 'tar -xzf "${HPC_ARCHIVE}" -C "${HPC_STAGE_DIR}/source"',
                    'rm -- "${HPC_ARCHIVE}"',
                    _WAIT_FOR_UNLINK,
                    "printf '%s\\n' " + manifest_word + " >\"${HPC_STAGE_DIR}/.controller-source-manifest-sha256\"",
                    "printf '%s\\n' " + sha_word + " >\"${HPC_STAGE_DIR}/.bundle-sha256\"",
                    'chmod -R a-w "${HPC_STAGE_DIR}"', 'mv -T -- "${HPC_STAGE_DIR}" ' + cached, "trap - EXIT",
                    publish, "echo HPC_SOURCE_CACHE_CREATED",
                ])
                with archive.open("rb") as stream:
                    result = self.command(extract, timeout=900, input=stream)
            if result.returncode:
                raise RuntimeError("remote bundle verification failed: " + result.stderr[-1500:])
            lines = result.stdout.splitlines()
            if not any(token in lines for token in ("HPC_SOURCE_CACHE_CREATED", "HPC_SOURCE_CACHE_HIT", "HPC_SOURCE_LEGACY_READY")):
                raise RuntimeError("remote source cache activation receipt missing")
        elif not any(token in lines for token in ("HPC_SOURCE_CACHE_HIT", "HPC_SOURCE_LEGACY_READY")):
            raise RuntimeError("remote source cache readiness receipt missing")
        legacy = "HPC_SOURCE_LEGACY_READY" in lines
        return {"source_manifest_sha256": manifest_sha, "cache_hit": "HPC_SOURCE_CACHE_HIT" in lines,
                **({"scratch_assets_reused": reused} if guard else {}),
                "legacy_source": legacy, "cache_path": None if legacy else cache,
                "source_path": base + "/source" if legacy else cache_source}

    def writers_stopped(self, fences):
        """True only when no remote process holds any of these lock files now. A busy lock or a
        failed connection gives False."""
        check = ("for HPC_FENCE in " + " ".join(map(shlex.quote, fences)) + "; do test -e \"$HPC_FENCE\" || continue; "
                 "flock -n \"$HPC_FENCE\" true || exit 75; done; echo HPC_WRITERS_STOPPED")
        try:
            result = self.command(check, timeout=60)
        except (OSError, subprocess.SubprocessError):
            return False
        return result.returncode == 0 and "HPC_WRITERS_STOPPED" in result.stdout.splitlines()

    def submit(self, campaign, task, placement):
        base = remote_root(self.settings, campaign)
        path = shlex.quote(base + "/jobs/" + task["job_name"] + ".sh")
        backend = campaign.get("spec", {}).get("backend", {})
        prepare = ("mkdir -p -- " + shlex.quote(output_dir(self.settings, campaign, task)) + " && "
                   if backend.get("managed_storage") else "")
        body = script(self.settings, campaign, task, placement)
        part = path + ".tmp"
        write = f'{prepare}cat > {part} && test "$(wc -c < {part})" -eq {len(body.encode())} && mv -f -- {part} {path}'
        receipt, lock, pending = (shlex.quote(base + "/receipts/" + task["job_name"] + suffix) for suffix in ("", ".lock", ".tmp"))
        sbatch = "sbatch --parsable --export=NIL " if backend.get("managed_storage") else "sbatch --parsable "
        marker = start_marker(base, task["job_name"])
        code = "\n".join([
            "set -u; umask 077",
            f"exec 9>{lock}; flock 9 || exit 1",
            f"if test -s {receipt}; then cat {receipt}; exit 0; fi",
            f"test ! -L {marker} || exit 1",
            f"{write} || {{ rm -f -- {part}; echo HPC_JOB_SCRIPT_NOT_SUBMITTED; exit 0; }}",
            f'HPC_ERROR=$(exec {sbatch}{path} </dev/null 2>&1 >{pending})',
            'HPC_RC=$?',
            """if [[ -n "$HPC_ERROR" ]]; then printf '%s\\n' "$HPC_ERROR" >&2; fi""",
            'if (( HPC_RC != 0 )); then',
            '  HPC_QUEUE_OK=1',
            f'  timeout 20 squeue -h -o %A -n {shlex.quote(task["job_name"])} >{pending} 2>/dev/null || HPC_QUEUE_OK=0',
            f"  if ! test -s {pending}; then",
            f"    test ! -L {marker} || exit 1",
            f"    HPC_INTERRUPTED={shlex.quote(_SUBMIT_INTERRUPTED)}",
            "    shopt -s nocasematch",
            '    [[ ! "$HPC_ERROR" =~ $HPC_INTERRUPTED ]] || exit 1',
            "    shopt -u nocasematch",
            f"    HPC_RETRY={shlex.quote(_SUBMIT_RETRY)}",
            '    if [[ "$HPC_ERROR" =~ $HPC_RETRY ]]; then echo HPC_SUBMISSION_WAITING; exit 0; fi',
            '    (( HPC_QUEUE_OK )) || exit 1',
            f"    ln -sT withdrawn {marker} || exit 1",
            "    echo HPC_SUBMISSION_REJECTED; exit 0",
            "  fi",
            "fi",
            f"mv -- {pending} {receipt} && cat {receipt}",
        ])
        try:
            result = self.command("bash -c " + shlex.quote(code), input=body)
        except (OSError, subprocess.SubprocessError) as exc:
            return {"outcome": "uncertain", "error": str(exc)}
        output = result.stdout.strip()
        match = re.fullmatch(r"(\d+)(?:;[A-Za-z0-9_.-]+)?", output)
        if result.returncode == 0 and match:
            return {"outcome": "accepted", "job_id": match[1]}
        # OpenSSH can retry after losing the reply that opens a multiplexed session.
        if re.search(r"(?m)^mux_client_request_session: ", result.stderr):
            return {"outcome": "uncertain", "error": result.stderr[-1500:]}
        if result.returncode == 0 and output == "HPC_JOB_SCRIPT_NOT_SUBMITTED":
            error = result.stderr[-1500:].strip()
            return {"outcome": "waiting", "error": "job script staging failed" + (": " + error if error else "")}
        if (result.returncode == 255 and not result.stdout
                and _SSH_CONNECT_ERROR.fullmatch(result.stderr.rstrip("\r\n"))):
            return {"outcome": "waiting", "error": result.stderr[-1500:]}
        outcome = _SUBMIT_OUTCOMES.get(output, "uncertain") if result.returncode == 0 else "uncertain"
        return {"outcome": outcome, "error": result.stderr[-1500:] or "submission receipt missing"}

    def withdraw(self, campaign, tasks, *, check_slurm_since=None):
        """Take back uncertain attempts that Slurm does not show. The receipt lock excludes a submission
        shell that still runs, and the start marker stops a job that Slurm creates later. A job script
        without the start guard comes from a version before 0.33.0, so its attempt stays uncertain."""
        base = remote_root(self.settings, campaign)
        names = [task["job_name"] for task in tasks]
        check = []
        if check_slurm_since is not None:
            if len(names) != 1:
                raise ValueError("an operator can withdraw only one attempt at a time")
            observe = shlex.quote(_observation_command(check_slurm_since, names))
            check = [f'look=$(bash -c {observe}) || {{ echo "$job unread"; exit; }}',
                     'test "$look" = "$(printf \'QUEUE\\nACCOUNTING\')" || { echo "$job slurm"; exit; }']
        code = "\n".join([
            "cd " + shlex.quote(base + "/receipts") + " || exit 1",
            'while test $# -gt 0; do (',
            'job=$1',
            'exec 9>"$job.lock"; flock -n 9 || { echo "$job busy"; exit; }',
            'if test -s "$job"; then echo "$job receipt $(cat "$job")"; exit; fi',
            'if test -s "../jobs/$job.sh" && ! grep -qxF -e "$2" "../jobs/$job.sh"; then echo "$job unguarded"; exit; fi',
            *check,
            'ln -sT withdrawn "$job.start" 2>/dev/null; echo "$job $(readlink "$job.start")"',
            "); shift 2; done"])
        words = [word for name in names for word in (name, start_guard(start_marker(base, name)))]
        result = self.command("bash -c " + shlex.quote(code) + " withdraw " + shlex.join(words))
        if result.returncode:
            raise RuntimeError("the check of a lost submission failed: " + result.stderr[-1500:])
        lines = dict(line.partition(" ")[::2] for line in result.stdout.splitlines())
        answers = {}
        for name in names:
            answer = lines.get(name, "")
            receipt = re.fullmatch(r"receipt (\d+)(?:;[A-Za-z0-9_.-]+)?", answer)
            answers[name] = ({"outcome": "accepted", "job_id": receipt[1]} if receipt
                             else {"outcome": "withdrawn"} if answer == "withdrawn"
                             else {"outcome": "uncertain", "error": UNPROVEN.get(answer, "the start marker cannot be read")})
        return answers

    def observe(self, since, tasks):
        """What Slurm reports for the attempts of these tasks, by job name. The tasks can belong to
        several campaigns; since is {"created_at": the earliest attempt}. A value is a
        RuntimeError when several Slurm jobs have that name, so only its campaign fails."""
        command = _observation_command(since["created_at"], (task["job_name"] for task in tasks))
        result = self.command(command, timeout=70)
        if result.returncode:
            raise RuntimeError("scheduler observation failed: " + result.stderr[-1500:])
        queue, accounting, ambiguous, section = {}, {}, set(), ""
        for line in result.stdout.splitlines():
            if line in ("QUEUE", "ACCOUNTING"):
                section = line
                continue
            row = line.split("|")
            if len(row) < 5:
                continue
            identity, name, state = (x.strip() for x in row[:3])
            if not section or not identity.isdigit() or not state:
                continue
            observation = {"job_id": identity, "job_name": name, "state": state.split()[0].rstrip("+"), "node_list": row[4].strip(), "source": section}
            if section == "QUEUE":
                pending = observation["state"] == "PENDING"
                estimate = row[5].strip() if pending and len(row) >= 6 else ""
                try:
                    datetime.fromisoformat(estimate)
                except ValueError:
                    estimate = None
                observation.update(pending_reason=row[3].strip() if pending else None, estimated_start=estimate,
                                   estimated_start_source="Slurm backfill hint; can change" if estimate else None)
            elif len(row) >= 13:
                observation.update(exit_code=row[3].strip(), elapsed_seconds=int(row[5] or 0), submit=row[6], start=row[7], end=row[8], alloc_tres=row[9], max_rss=row[10] or None, total_cpu=row[11] or None, tres_usage_in_max=row[12] or None)
            existing = queue.get(name) or accounting.get(name)
            if existing and existing["job_id"] != identity:
                ambiguous.add(name)
            (queue if section == "QUEUE" else accounting)[name] = observation
        values = {}
        for name in accounting.keys() | queue.keys():
            record = dict(accounting.get(name, {}))
            if name in queue:
                # Accounting can lag a live allocation or become terminal while
                # epilog still runs. Queue state owns progression until the job
                # disappears, while accounting continues to supply its details.
                if name in accounting:
                    record["accounting_state"] = accounting[name]["state"]
                    record["accounting_node_list"] = accounting[name]["node_list"]
                record.update(queue[name])
            record["sources"] = [source for source, rows in (("QUEUE", queue), ("ACCOUNTING", accounting)) if name in rows]
            record["observed_at"] = store.now()
            values[name] = RuntimeError("multiple scheduler jobs match one submission intent") if name in ambiguous else record
        return values

    def collect(self, campaign, task):
        local = store.root(campaign["id"]) / "results" / task["task_id"]
        local.mkdir(parents=True, exist_ok=True)
        includes = ["/" + hardware_class.EVIDENCE_DIR + "/", "/" + hardware_class.EVIDENCE_DIR + "/***"]
        for output in task["spec"]["outputs"]:
            includes += ["/" + str(parent) + "/" for parent in reversed(Path(output).parents) if str(parent) != "."]
            includes.append("/" + re.sub(r"([*?\[\]\\])", r"\\\1", output))
        self.transfer(local, output_dir(self.settings, campaign, task) + "/", pull=True, include=includes)
        logs = remote_root(self.settings, campaign) + "/logs/"
        for log in (task["job_name"] + ".out", task["job_name"] + ".err"):
            try:
                self.transfer(local / log, logs + log, pull=True)
            except RuntimeError:
                pass
        return local

    def cancel(self, job_ids):
        if not all(str(x).isdigit() for x in job_ids):
            raise CampaignError("invalid scheduler identity")
        if job_ids:
            result = self.command("timeout 20 scancel " + " ".join(job_ids), timeout=30)
            if result.returncode:
                raise RuntimeError(result.stderr[-1500:])

    def probe(self):
        command = "set -e; export PATH=/modules/user-resources/bin:$PATH; printf 'NODES\\n'; timeout 25 scontrol show node -o; printf 'PARTITIONS\\n'; timeout 20 scontrol show partition -o; printf 'QOS\\n'; timeout 20 sacctmgr -n -P show qos format=Name,MaxWall,MaxJobsPerUser,MaxSubmitJobsPerUser,MaxTRESPerUser; printf 'ASSOCIATIONS\\n'; timeout 20 sacctmgr -n -P show assoc where user=$(whoami) format=Account,QOS,MaxJobs,MaxSubmitJobs,GrpTRES,MaxWallDurationPerJob; printf 'ACCOUNT_LIMITS\\n'; timeout 20 sacctmgr -n -P show assoc where account=" + shlex.quote(self.settings["account"]) + " format=Account,User,GrpTRES,GrpJobs,GrpSubmitJobs; printf 'GROUPS\\n'; id -Gn; printf 'FAIRSHARE\\n'; timeout 15 sshare -U -n -P -o Account,User,FairShare,EffectvUsage; printf 'ALLOCATION\\n'; " + allocation.query(*map(shlex.quote, (self.settings["account"], self.settings["qos"])))
        result = self.command(command, timeout=150)
        if result.returncode:
            raise RuntimeError("backend probe failed: " + result.stderr[-1500:])
        return catalog.parse(result.stdout, self.settings["account"], self.settings["qos"])
