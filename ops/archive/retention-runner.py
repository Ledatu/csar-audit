#!/usr/bin/env python3
"""Bounded supervisor for the verified retention CLI; no database/S3 SDK copy."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import uuid


class IncompletePhase(Exception):
    """A recorded child outcome requires durable-state reconciliation."""


def child_output(value):
    """Bound private failure evidence; never retain credential values."""
    raw = value if isinstance(value, bytes) else (value or "").encode("utf-8")
    text = raw.decode("utf-8", errors="replace")
    safe = text
    for name, secret in os.environ.items():
        if secret and re.search(r"PASSWORD|PASSWD|TOKEN|SECRET|DSN|PRIVATE_KEY|DATABASE_URL|ACCESS_KEY", name, re.I):
            safe = safe.replace(secret, "[redacted]")
    safe = re.sub(r"[a-zA-Z][a-zA-Z0-9+.-]*://[^\s<>]+", "[redacted-url]", safe)
    safe = re.sub(r"(?i)\b(?:Bearer|Basic)\s+[a-zA-Z0-9._~+/=-]+", "[redacted-auth]", safe)
    safe = re.sub(r"(?im)\bauthorization\s*[:=]\s*[^\r\n]+", "authorization=[redacted]", safe)
    safe = re.sub(r"(?is)-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----",
                  "[redacted-private-key]", safe)
    safe = re.sub(r"(?i)\b(password|passwd|pwd|token|secret|private_key|access_key|authorization)[\"']?\s*[:=]\s*"
                  r"(?:'[^']*'|\"[^\"]*\"|[^\s;,]+)", r"\1=[redacted]", safe)
    return {"tail": safe[-4096:], "truncated": len(safe) > 4096,
            "redacted": safe != text, "sha256": hashlib.sha256(raw).hexdigest()}


def progress_key(run):
    return tuple(run.get(key) for key in ["state", "jobs", "rows", "restored_jobs",
                                          "verified_jobs", "retired_rows", "export_complete"])


def next_phase(state, allow_retirement):
    return {"exporting": "export", "sealed": "restore", "restored": "retire" if allow_retirement else None,
            "retiring": "retire" if allow_retirement else None, "complete": None}[state]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--settings", required=True, type=Path)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--until-complete", action="store_true",
                        help="drain one fixed cohort during a bounded daily activation")
    args = parser.parse_args()
    if not args.execute:
        parser.error("explicit --execute required; use the CLI preview for read-only inspection")
    if args.settings.stat().st_mode & 0o077:
        parser.error("settings must be protected mode0600")
    cfg = json.loads(args.settings.read_text())
    if not isinstance(cfg.get("allow_retirement", False), bool):
        parser.error("allow_retirement must be an explicit boolean")
    if args.until_complete and not cfg.get("allow_retirement", False):
        parser.error("until-complete requires previously qualified retirement activation")
    scope = cfg.get("restore_scope", "full")
    dates = cfg.get("restore_dates", "auto")
    if scope not in ["full", "selected_dates"]:
        parser.error("restore_scope must be full or selected_dates")
    if dates != "auto" and (not isinstance(dates, list) or not 1 <= len(dates) <= 7
                             or not all(isinstance(v, str) and len(v) == 10 for v in dates)):
        parser.error("restore_dates must be auto or a list of up to seven UTC dates")
    directory = Path(cfg["receipt_dir"])
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    if directory.stat().st_mode & 0o077:
        parser.error("receipt directory must be mode0700")
    phase_budget = int(cfg.get("max_runtime_seconds", 600))
    steps = int(cfg.get("batch_steps", 16))
    interval = cfg.get("batch_interval_ms", 1000)
    if not 30 <= phase_budget <= 3600 or not 1 <= steps <= 1000:
        parser.error("runtime or batch budget outside bounds")
    budget = phase_budget
    resume_delay = cfg.get("daily_resume_delay_seconds", 15)
    if args.until_complete:
        budget = cfg.get("daily_runtime_seconds", 23 * 3600)
        if type(budget) is not int or not 30 <= budget <= 23 * 3600:
            parser.error("daily runtime must be an integer between 30 and 82800 seconds")
        if type(resume_delay) is not int or not 1 <= resume_delay <= 60:
            parser.error("daily resume delay must be an integer between 1 and 60 seconds")
    if type(interval) is not int or not 100 <= interval <= 60000:
        parser.error("batch interval must be an integer between 100 and 60000 milliseconds")
    workers = cfg.get("workers", 1)
    if type(workers) is not int or not 1 <= workers <= 4:
        parser.error("workers must be an integer between one and four")
    started = time.monotonic()
    lock = (directory / "runner.lock").open("a")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise SystemExit("retention runner already active; no competing execution") from None
    pointer = directory / "current-run.json"
    run_id = json.loads(pointer.read_text())["id"] if pointer.exists() else None

    def save_current(run):
        with tempfile.NamedTemporaryFile(mode="w", dir=directory, delete=False) as stream:
            json.dump(run, stream)
            stream.flush()
            os.fsync(stream.fileno())
            temporary = Path(stream.name)
        temporary.replace(pointer)

    def command(phase):
        argv = [cfg["binary"], "retention", phase, "--config", cfg["writer_config"],
                "--source-database", cfg.get("source_database", "csar_audit")]
        if phase != "begin":
            argv += ["--run", run_id]
        if phase not in ["status", "preview"]:
            health = cfg.get("health_gate_command")
            if not isinstance(health, list) or not health or not all(isinstance(v,str) and v for v in health):
                raise SystemExit("qualified host health gate is required before any mutation")
            while True:
                check = subprocess.run(health, capture_output=True, timeout=15)
                if check.returncode == 0:
                    break
                if not args.until_complete or budget-(time.monotonic()-started)<=65:
                    raise SystemExit("host health gate refused progress; hot history preserved")
                print(json.dumps({"outcome":"waiting-for-health","phase":phase}),flush=True)
                time.sleep(60)
            argv += ["--execute"]
        if phase in ["export", "restore", "retire"]:
            argv += ["--max-steps", str(steps), "--interval", str(interval) + "ms"]
        if phase in ["export", "restore"]:
            argv += ["--workers", str(workers)]
        if phase in ["restore", "retire"]:
            argv += ["--reader-config", cfg["reader_config"]]
        if phase == "plan-restore":
            argv += ["--restore-dates", dates if dates == "auto" else ",".join(dates)]
        # Bound each child independently. A timeout is uncertain progress; the
        # next invocation reconciles durable status rather than replaying work.
        remaining = budget - (time.monotonic() - started)
        if args.until_complete:
            remaining = min(remaining, phase_budget)
        if remaining <= 5:
            raise SystemExit("runtime budget exhausted before starting another phase; progress retained")
        child_env = dict(os.environ)
        # Container adapters must enforce this limit inside the container too:
        # terminating a Docker client alone does not terminate its worker.
        child_env["CSAR_AUDIT_RETENTION_TIMEOUT_SECONDS"] = str(max(1, int(remaining) - 5))
        try:
            result = subprocess.run(argv, text=True, capture_output=True,
                                    timeout=remaining, env=child_env)
            report = None
            if result.returncode == 0:
                try:
                    candidate = json.loads(result.stdout)
                    run = candidate["run"]
                    if str(uuid.UUID(run["id"])) != run["id"] or run["state"] not in [
                            "exporting", "sealed", "restored", "retiring", "complete"]:
                        raise ValueError("invalid durable status")
                    if phase != "begin" and run["id"] != run_id:
                        raise ValueError("durable cohort identity changed")
                    # A completed historical cohort keeps its original policy;
                    # a later daily cohort may explicitly choose full restore.
                    if run["state"] != "complete" and run.get("restore_scope", "full") not in ["full", scope]:
                        raise ValueError("durable restore scope differs from configuration")
                    report = candidate
                except (ValueError, KeyError, TypeError):
                    pass
            receipt = {"phase": phase, "exit": result.returncode, "report": report}
            if report is None:
                receipt["diagnostics"] = {"stdout": child_output(result.stdout),
                                          "stderr": child_output(result.stderr)}
        except subprocess.TimeoutExpired as exc:
            receipt = {"phase": phase, "uncertain_timeout": True,
                       "diagnostics": {"stdout": child_output(exc.output),
                                       "stderr": child_output(exc.stderr)}}
            report = None
        path = directory / ("attempt-" + str(time.time_ns()) + "-" + str(uuid.uuid4()) + ".json")
        descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(descriptor, "w") as stream:
            json.dump(receipt, stream)
            stream.flush()
            os.fsync(stream.fileno())
        if report is None:
            if args.until_complete and phase not in ["status", "begin"]:
                raise IncompletePhase()
            raise SystemExit("retention phase incomplete; protected receipt retained; reconcile before resuming")
        save_current(report["run"])
        return report["run"]

    run = command("status") if run_id else command("begin")
    run_id = run["id"]
    if run["state"] == "complete":
        run = command("begin")
        run_id = run["id"]
    stalled = 0
    while time.monotonic() - started < budget - 5:
        previous = progress_key(run)
        try:
            if (run["state"] == "sealed" and scope == "selected_dates"
                    and run.get("restore_scope", "full") == "full" and run["rows"] > 0):
                run = command("plan-restore")
            phase = next_phase(run["state"], cfg.get("allow_retirement", False))
            if phase is None:
                break
            run = command(phase)
            if phase == "export" and run["export_complete"]:
                run = command("seal")
            elif phase == "retire" and run["retired_rows"] == run["rows"]:
                run = command("finish")
            stalled = 0
        except IncompletePhase:
            # A timeout/lost response can commit work. Observe the SAME cohort;
            # never begin another after an uncertain successful finish.
            run = command("status")
            stalled = stalled + 1 if progress_key(run) == previous else 0
            if stalled >= 3:
                raise SystemExit("daily retention stopped after repeated failure without progress") from None
            if run["state"] != "complete":
                time.sleep(min(resume_delay, max(0, budget - (time.monotonic() - started) - 5)))
    if args.until_complete and run["state"] != "complete":
        raise SystemExit("daily runtime exhausted; fixed cohort preserved for continuation")
    print(json.dumps({"run": run, "retirement_allowed": cfg.get("allow_retirement", False)}))


if __name__ == "__main__":
    main()
