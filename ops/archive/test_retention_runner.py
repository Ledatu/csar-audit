"""Exercise supervisor progression without PostgreSQL, cloud access or secrets."""
import json
import hashlib
import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock


RUNNER = Path(__file__).with_name("retention-runner.py")
FAKE = '''#!/usr/bin/env python3
import json,sys,pathlib,os
limit=int(os.environ.get("CSAR_AUDIT_RETENTION_TIMEOUT_SECONDS","0"))
if not 1 <= limit <= 25: raise SystemExit("child lifetime exceeds fixture budget")
p=pathlib.Path(__file__).with_name("phases.json")
phases=json.loads(p.read_text()) if p.exists() else []
phase=sys.argv[2];phases.append(phase);p.write_text(json.dumps(phases))
if phase in ["export","restore","retire"]:
 p=p.with_name("intervals.json")
 intervals=json.loads(p.read_text()) if p.exists() else []
 intervals.append(sys.argv[sys.argv.index("--interval")+1]);p.write_text(json.dumps(intervals))
if phase in ["export","restore"]:
 p=p.with_name("workers.json")
 workers=json.loads(p.read_text()) if p.exists() else []
 workers.append(sys.argv[sys.argv.index("--workers")+1]);p.write_text(json.dumps(workers))
durable=pathlib.Path(__file__).with_name("durable-state.txt")
state=durable.read_text() if phase=="status" else {"begin":"exporting","export":"exporting","seal":"sealed","restore":"restored","retire":"retiring","finish":"complete","plan-restore":"sealed"}[phase]
durable.write_text(state)
scope=pathlib.Path(__file__).with_name("scope.txt")
if phase=="plan-restore":
 scope.write_text("selected_dates")
 pathlib.Path(__file__).with_name("dates.txt").write_text(sys.argv[sys.argv.index("--restore-dates")+1])
print(json.dumps({"run":{"id":"00000000-0000-4000-8000-000000000001","state":state,"rows":200,"retired_rows":200 if state in ["retiring","complete"] else 0,"export_complete":True,"restore_scope":scope.read_text() if scope.exists() else "full"}}))
'''


class RunnerTest(unittest.TestCase):
    def run_fixture(self, root, *, allow=False, health=True, binary=FAKE, interval=None, scope=None, dates="auto", workers=None, daily=False, daily_budget=None, delay=1):
        executable = root / "fake-archive"
        executable.write_text(binary)
        executable.chmod(0o700)
        settings = root / "settings.json"
        config = {
            "binary": str(executable), "writer_config": str(root / "writer.yaml"),
            "reader_config": str(root / "reader.yaml"), "receipt_dir": str(root / "receipts"),
            "max_runtime_seconds": 30, "batch_steps": 1, "allow_retirement": allow,
            "health_gate_command": [sys.executable, "-c", "raise SystemExit(%d)" % (0 if health else 1)],
        }
        if interval is not None:
            config["batch_interval_ms"] = interval
        if workers is not None:
            config["workers"] = workers
        if scope is not None:
            config["restore_scope"] = scope
            config["restore_dates"] = dates
        if daily_budget is not None:
            config["daily_runtime_seconds"] = daily_budget
        config["daily_resume_delay_seconds"] = delay
        settings.write_text(json.dumps(config))
        settings.chmod(0o600)
        argv=[sys.executable, str(RUNNER), "--settings", str(settings), "--execute"]
        if daily:
            argv.append("--until-complete")
        return subprocess.run(argv,
                              capture_output=True, text=True, timeout=10)

    def test_failed_child_keeps_private_bounded_diagnostics(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            message = "private child failure " + "x" * 5000
            binary = "#!/usr/bin/env python3\nimport sys\nprint('partial output')\nprint(" + repr(message) + ", file=sys.stderr)\nraise SystemExit(7)\n"
            result = self.run_fixture(root, binary=binary)
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn(message, result.stderr)
            receipts = list((root / "receipts").glob("attempt-*.json"))
            self.assertEqual(len(receipts), 1)
            self.assertEqual(receipts[0].stat().st_mode & 0o777, 0o600)
            receipt = json.loads(receipts[0].read_text())
            self.assertEqual(receipt["exit"], 7)
            self.assertEqual(receipt["diagnostics"]["stdout"]["tail"], "partial output\n")
            error = receipt["diagnostics"]["stderr"]
            self.assertEqual(len(error["tail"]), 4096)
            self.assertTrue(error["truncated"])
            self.assertEqual(error["sha256"], hashlib.sha256((message + "\n").encode()).hexdigest())

    def test_timeout_keeps_partial_bytes_without_advancing_cohort(self):
        spec = importlib.util.spec_from_file_location("retention_runner_diagnostics", RUNNER)
        runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(runner)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            settings = root / "settings.json"
            settings.write_text(json.dumps({"binary": "fixture-archive", "writer_config": "writer.yaml",
                                           "receipt_dir": str(root / "receipts"),
                                           "health_gate_command": ["fixture-health"]}))
            settings.chmod(0o600)
            outcomes = [subprocess.CompletedProcess(["fixture-health"], 0),
                        subprocess.TimeoutExpired(["fixture-archive"], 25, output=b"partial stdout", stderr=b"partial error")]
            original_open = Path.open
            def tracked_open(path, *args, **kwargs):
                opened = original_open(path, *args, **kwargs)
                if path.name == "runner.lock":
                    self.addCleanup(opened.close)
                return opened
            with mock.patch.object(Path, "open", autospec=True, side_effect=tracked_open), \
                 mock.patch.object(sys, "argv", [str(RUNNER), "--settings", str(settings), "--execute"]), \
                 mock.patch.object(runner.subprocess, "run", side_effect=outcomes), \
                 self.assertRaisesRegex(SystemExit, "phase incomplete"):
                runner.main()
            receipt = json.loads(next((root / "receipts").glob("attempt-*.json")).read_text())
            self.assertTrue(receipt["uncertain_timeout"])
            self.assertEqual(receipt["diagnostics"]["stdout"]["tail"], "partial stdout")
            self.assertEqual(receipt["diagnostics"]["stderr"]["tail"], "partial error")
            self.assertFalse((root / "receipts/current-run.json").exists())

    def test_partial_diagnostics_tolerate_missing_and_non_utf8_output(self):
        spec = importlib.util.spec_from_file_location("retention_runner_partial_output", RUNNER)
        runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(runner)
        self.assertEqual(runner.child_output(None)["tail"], "")
        raw = b"\xffpartial failure"
        result = runner.child_output(raw)
        self.assertIn("partial failure", result["tail"])
        self.assertEqual(result["sha256"], hashlib.sha256(raw).hexdigest())

    def test_failure_diagnostics_redact_credentials_and_keep_error_context(self):
        spec = importlib.util.spec_from_file_location("retention_runner_redaction", RUNNER)
        runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(runner)
        dsn = "postgres://fixture-user:fixture-password@localhost/fixture-db"
        message = "connect refused " + dsn + " password='quoted fixture value' token=inline-fixture Bearer bearer-fixture"
        with mock.patch.dict(os.environ, {"AUDIT_RETENTION_DATABASE_URL": dsn}):
            result = runner.child_output(message)
        for secret in (dsn, "fixture-password", "quoted fixture value", "inline-fixture", "bearer-fixture"):
            self.assertNotIn(secret, result["tail"])
        self.assertIn("connect refused", result["tail"])
        self.assertTrue(result["redacted"])
        self.assertEqual(result["sha256"], hashlib.sha256(message.encode()).hexdigest())
        unknown = runner.child_output('request failed https://fixture.invalid/path?token=unknown-fixture')
        self.assertNotIn('unknown-fixture', unknown['tail'])
        signed = runner.child_output('request failed\nAuthorization: AWS4-HMAC-SHA256 Credential=fixture, Signature=fixture-signature\n')
        self.assertNotIn('fixture-signature', signed['tail'])
        self.assertIn('request failed', signed['tail'])

    def test_default_stops_after_full_restore(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result = self.run_fixture(root)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads((root / "phases.json").read_text()),
                             ["begin", "export", "seal", "restore"])
            self.assertEqual(json.loads(result.stdout)["run"]["state"], "restored")
            self.assertEqual(json.loads((root / "intervals.json").read_text()),
                             ["1000ms", "1000ms"])

    def test_worker_limit_is_opt_in_and_validated(self):
        for workers in [None, 4]:
            with self.subTest(workers=workers), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                result = self.run_fixture(root, workers=workers)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(json.loads((root / "workers.json").read_text()),
                                 [str(workers or 1)] * 2)
        for workers in [0, 5, True, "4"]:
            with self.subTest(workers=workers), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                result = self.run_fixture(root, workers=workers)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse((root / "phases.json").exists())

    def test_configured_interval_reaches_all_work_phases(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result = self.run_fixture(root, allow=True, interval=100)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads((root / "intervals.json").read_text()),
                             ["100ms", "100ms", "100ms"])

    def test_invalid_interval_refuses_before_any_command(self):
        for interval in [0, 99, 60001, True, "100"]:
            with self.subTest(interval=interval), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                result = self.run_fixture(root, interval=interval)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse((root / "phases.json").exists())

    def test_explicit_retirement_finishes_only_after_all_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result = self.run_fixture(root, allow=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads((root / "phases.json").read_text()),
                             ["begin", "export", "seal", "restore", "retire", "finish"])

    def test_selected_dates_require_explicit_plan_before_restore(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            result=self.run_fixture(root,scope="selected_dates",dates=["2026-01-01","2026-01-03"])
            self.assertEqual(result.returncode,0,result.stderr)
            self.assertEqual(json.loads((root/"phases.json").read_text()),
                             ["begin","export","seal","plan-restore","restore"])
            self.assertEqual((root/"dates.txt").read_text(),"2026-01-01,2026-01-03")
            self.assertEqual(json.loads(result.stdout)["run"]["restore_scope"],"selected_dates")

    def test_unknown_restore_policy_refuses_before_execution(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            result=self.run_fixture(root,scope="unverified")
            self.assertNotEqual(result.returncode,0)
            self.assertFalse((root/"phases.json").exists())

    def test_failed_health_gate_prevents_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result = self.run_fixture(root, health=False)
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse((root / "phases.json").exists())

    def test_inherited_timeout_cannot_expand_child_budget(self):
        with tempfile.TemporaryDirectory() as directory, mock.patch.dict(
                os.environ, {"CSAR_AUDIT_RETENTION_TIMEOUT_SECONDS": "99999"}):
            result = self.run_fixture(Path(directory))
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_invalid_success_output_is_recorded_and_stops(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result = self.run_fixture(root, binary='#!/usr/bin/env python3\nprint("invalid")\n')
            self.assertNotEqual(result.returncode, 0)
            receipts = list((root / "receipts").glob("attempt-*.json"))
            self.assertEqual(len(receipts), 1)
            receipt = json.loads(receipts[0].read_text())
            self.assertIsNone(receipt["report"])
            self.assertEqual(receipt["diagnostics"]["stdout"]["tail"], "invalid\n")
            self.assertFalse((root / "receipts/current-run.json").exists())

    def test_daily_drains_one_cohort_and_bounds_each_child(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            result=self.run_fixture(root,allow=True,daily=True,daily_budget=82800)
            self.assertEqual(result.returncode,0,result.stderr)
            self.assertEqual(json.loads((root/"phases.json").read_text()),
                             ["begin","export","seal","restore","retire","finish"])
            self.assertEqual(json.loads(result.stdout)["run"]["state"],"complete")

    def test_daily_requires_qualified_retirement_activation(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            result=self.run_fixture(root,daily=True)
            self.assertNotEqual(result.returncode,0)
            self.assertFalse((root/"phases.json").exists())

    def test_daily_reconciles_lost_finish_without_beginning_another_cohort(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            binary=FAKE.replace('scope=pathlib.Path',
                                'if phase=="finish": raise SystemExit(1)\nscope=pathlib.Path')
            result=self.run_fixture(root,allow=True,daily=True,binary=binary)
            self.assertEqual(result.returncode,0,result.stderr)
            self.assertEqual(json.loads((root/"phases.json").read_text()),
                             ["begin","export","seal","restore","retire","finish","status"])
            self.assertEqual(json.loads(result.stdout)["run"]["state"],"complete")

    def test_daily_stops_after_repeated_failure_without_progress(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            binary=FAKE.replace('scope=pathlib.Path',
                                'if phase=="export": raise SystemExit(1)\nscope=pathlib.Path')
            result=self.run_fixture(root,allow=True,daily=True,binary=binary)
            self.assertNotEqual(result.returncode,0)
            self.assertIn("repeated failure without progress",result.stderr)
            self.assertEqual(json.loads((root/"phases.json").read_text()),
                             ["begin","export","status","export","status","export","status"])

    def test_daily_reconciles_partial_child_before_resuming_same_cohort(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            binary=FAKE.replace('scope=pathlib.Path','''marker=pathlib.Path(__file__).with_name("lost-retire.txt")
if phase=="retire" and not marker.exists():
 marker.write_text("committed")
 raise SystemExit(1)
scope=pathlib.Path''')
            result=self.run_fixture(root,allow=True,daily=True,binary=binary)
            self.assertEqual(result.returncode,0,result.stderr)
            phases=json.loads((root/"phases.json").read_text())
            self.assertEqual(phases.count("begin"),1)
            self.assertEqual(phases[-4:],["retire","status","retire","finish"])

    def test_cohort_identity_drift_refuses_progress(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            binary=FAKE.replace('"id":"00000000-0000-4000-8000-000000000001"',
                                '"id":"00000000-0000-4000-8000-000000000001" if phase=="begin" else "00000000-0000-4000-8000-000000000002"')
            result=self.run_fixture(root,allow=True,binary=binary)
            self.assertNotEqual(result.returncode,0)
            self.assertEqual(json.loads((root/"phases.json").read_text()),["begin","export"])

    def test_daily_reconciled_scope_drift_refuses_retirement(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            binary=FAKE.replace('scope=pathlib.Path',
                                'if phase=="restore": raise SystemExit(1)\nscope=pathlib.Path')
            binary=binary.replace('scope.read_text() if scope.exists() else "full"',
                                  '"selected_dates" if phase=="status" else "full"')
            result=self.run_fixture(root,allow=True,daily=True,binary=binary)
            self.assertNotEqual(result.returncode,0)
            self.assertEqual(json.loads((root/"phases.json").read_text()),
                             ["begin","export","seal","restore","status"])

    def test_completed_selected_cohort_allows_next_daily_full_cohort(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            receipts=root/"receipts"
            receipts.mkdir(mode=0o700)
            (receipts/"current-run.json").write_text(json.dumps({
                "id":"00000000-0000-4000-8000-000000000002", "state":"complete",
                "restore_scope":"selected_dates"}))
            (root/"durable-state.txt").write_text("complete")
            binary=FAKE.replace('"id":"00000000-0000-4000-8000-000000000001"',
                                '"id":"00000000-0000-4000-8000-000000000002" if phase=="status" else "00000000-0000-4000-8000-000000000001"')
            binary=binary.replace('scope.read_text() if scope.exists() else "full"',
                                  '"selected_dates" if phase=="status" else "full"')
            result=self.run_fixture(root,allow=True,daily=True,binary=binary)
            self.assertEqual(result.returncode,0,result.stderr)
            self.assertEqual(json.loads((root/"phases.json").read_text()),
                             ["status","begin","export","seal","restore","retire","finish"])
            self.assertEqual(json.loads(result.stdout)["run"]["restore_scope"],"full")

    def test_daily_invalid_budget_and_delay_refuse_before_execution(self):
        for budget in [0,29,82801,True,"82800"]:
            with self.subTest(budget=budget),tempfile.TemporaryDirectory() as directory:
                root=Path(directory)
                result=self.run_fixture(root,allow=True,daily=True,daily_budget=budget)
                self.assertNotEqual(result.returncode,0)
                self.assertFalse((root/"phases.json").exists())
        for delay in [0,61,True,"15"]:
            with self.subTest(delay=delay),tempfile.TemporaryDirectory() as directory:
                root=Path(directory)
                result=self.run_fixture(root,allow=True,daily=True,delay=delay)
                self.assertNotEqual(result.returncode,0)
                self.assertFalse((root/"phases.json").exists())

    def test_daily_timer_has_only_one_calendar_trigger(self):
        timer=RUNNER.with_name("csar-audit-retention-daily.timer").read_text()
        self.assertIn("OnCalendar=*-*-* 00:00:00 UTC",timer)
        self.assertNotIn("OnUnitInactiveSec",timer)
        service=RUNNER.with_name("csar-audit-retention-daily.service").read_text()
        self.assertIn("--until-complete",service)
        self.assertIn("Restart=no",service)


if __name__ == "__main__":
    unittest.main()

class AutomaticWaitTest(unittest.TestCase):
    def test_daily_wait_preserves_phase_and_budget_without_executing_unhealthy_child(self):
        spec=importlib.util.spec_from_file_location('auto_runner',RUNNER)
        runner=importlib.util.module_from_spec(spec);spec.loader.exec_module(runner)
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);receipts=root/'receipts'
            config=dict(binary='archive',writer_config='writer',reader_config='reader',receipt_dir=str(receipts),
                        max_runtime_seconds=30,batch_steps=1,allow_retirement=True,health_gate_command=['health'])
            settings=root/'settings.json';settings.write_text(json.dumps(config));settings.chmod(0o600)
            phases=[];checks=[]
            def run(argv,**kwargs):
                if argv==['health']:
                    checks.append(1)
                    return subprocess.CompletedProcess(argv,1 if len(checks)<4 else 0)
                phase=argv[2];phases.append(phase)
                state={'begin':'exporting','export':'exporting','seal':'sealed','restore':'restored','retire':'retiring','finish':'complete'}[phase]
                return subprocess.CompletedProcess(argv,0,json.dumps(dict(run=dict(id='00000000-0000-4000-8000-000000000001',state=state,rows=200,retired_rows=200,export_complete=True))),'')
            def sleep(seconds):
                self.assertEqual(phases,[])
                self.assertEqual(seconds,60)
            with mock.patch.object(sys,'argv',['runner','--settings',str(settings),'--execute','--until-complete']),mock.patch.object(runner.subprocess,'run',side_effect=run),mock.patch.object(runner.time,'sleep',side_effect=sleep) as sleeping:
                runner.main()
            self.assertEqual(sleeping.call_count,3)
            self.assertEqual(phases,['begin','export','seal','restore','retire','finish'])
            self.assertEqual(json.loads((receipts/'current-run.json').read_text())['state'],'complete')
