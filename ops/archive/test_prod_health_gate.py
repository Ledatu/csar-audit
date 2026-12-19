"""Exercise observation races and fail-closed limits without production access."""
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest import mock


SOURCE = Path(__file__).with_name("prod-health-gate.py")


class HealthGateTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name).resolve()
        (self.root / "receipts").mkdir(mode=0o700)
        (self.root / "deployment.json").write_text(json.dumps({
            "release_dir": str(self.root),
            "health_receipt_dir": str(self.root / "receipts"),
        }))
        for name in ["health-limits.json", "restore-accepted.json"]:
            (self.root / name).write_text("{}")
        spec = importlib.util.spec_from_file_location("qualified_health", SOURCE)
        self.gate = importlib.util.module_from_spec(spec)
        with mock.patch.dict(os.environ, {"CSAR_AUDIT_RETENTION_CONFIG_ROOT": str(self.root)}):
            spec.loader.exec_module(self.gate)

    def test_archive_completed_during_probe_uses_completion_time(self):
        clock = [100.0]
        lock = threading.Lock()

        def peer(name):
            with lock:
                clock[0] += 0.25
                return name, {"last_archive": clock[0], "wal_bytes": 1024, "pending_segments": 0, "oldest_pending": 0}

        with mock.patch.object(self.gate, "peer", peer), mock.patch.object(
                self.gate.time, "time", side_effect=lambda: clock[0]):
            peers, observed_at = self.gate.observe_peers()
        self.assertGreater(observed_at, 100.0)
        for row in peers.values():
            self.gate.check_wal(row, {"max_wal_bytes": 2048}, observed_at)

    def test_stale_archive_and_excess_wal_still_refuse(self):
        for row, expected in [
            ({"last_archive": 0, "wal_bytes": 1024}, "archive age"),
            ({"last_archive": 400, "wal_bytes": 2049}, "directory"),
            ({"last_archive": 401, "wal_bytes": 1024}, "archive age"),
        ]:
            with self.subTest(row=row), self.assertRaisesRegex(self.gate.GateFailure, expected):
                self.gate.check_wal(row, {"max_wal_bytes": 2048}, 400)

    def test_fresh_uploads_do_not_hide_old_pending_wal(self):
        row = {"last_archive": 399, "wal_bytes": 1024, "pending_segments": 20, "oldest_pending": 100}
        with self.assertRaisesRegex(self.gate.GateFailure, "oldest pending age"):
            self.gate.check_wal(row, {"max_wal_bytes": 2048}, 400)
        self.assertEqual(self.gate.CONTEXT["pending_age_seconds"], 300)

    def test_pending_boundaries_and_drained_queue(self):
        row = {"last_archive": 399, "wal_bytes": 1024, "pending_segments": 64, "oldest_pending": 280}
        self.gate.check_wal(row, {"max_wal_bytes": 2048}, 400)
        for changes, expected in [({"pending_segments": 65}, "segment budget"),
                                  ({"oldest_pending": 279.9}, "oldest pending age"),
                                  ({"oldest_pending": 401}, "oldest pending age")]:
            with self.subTest(changes=changes), self.assertRaisesRegex(self.gate.GateFailure, expected):
                self.gate.check_wal(dict(row, **changes), {"max_wal_bytes": 2048}, 400)
        for oldest in [0, 100]:
            self.gate.check_wal(dict(row, pending_segments=0, oldest_pending=oldest),
                                {"max_wal_bytes": 2048}, 400)

    def test_missing_or_invalid_pending_metrics_refuse(self):
        row = {"last_archive": 399, "wal_bytes": 1024, "pending_segments": 0, "oldest_pending": 0}
        for key in ["pending_segments", "oldest_pending"]:
            for value in [None, -1, float("nan"), float("inf"), True]:
                with self.subTest(key=key, value=value), self.assertRaisesRegex(self.gate.GateFailure, "observation"):
                    self.gate.check_wal(dict(row, **{key: value}), {"max_wal_bytes": 2048}, 400)
        with self.assertRaisesRegex(self.gate.GateFailure, "observation"):
            self.gate.check_wal(dict(row, pending_segments=0.5), {"max_wal_bytes": 2048}, 400)

    def test_failure_receipt_is_protected_and_excludes_raw_exception(self):
        self.gate.CONTEXT.update(wal_bytes=1024, archive_age_seconds=301)
        output = io.StringIO()
        with contextlib.redirect_stderr(output):
            self.gate.record_failure(ValueError("sensitive provider diagnostic"))
        self.assertNotIn("sensitive", output.getvalue())
        report = json.loads(output.getvalue())
        self.assertTrue(report["receipt_saved"])
        receipt = next((self.root / "receipts").glob("health-failure-*.json"))
        self.assertEqual(receipt.stat().st_mode & 0o777, 0o600)
        saved = json.loads(receipt.read_text())
        self.assertEqual(saved["gate"], "observer_error")
        self.assertEqual(saved["observation"]["archive_age_seconds"], 301)


if __name__ == "__main__":
    unittest.main()

class AutoRecoveryTest(HealthGateTest):
    def row(self):
        return dict(system_id='sid',container_id='container',postmaster_start='start',
                    stats_reset='reset',failed_count=1,archived_count=10,
                    last_failure=100,last_archive=199,pending_segments=0)
    def test_requires_continuous_drained_progress_and_resets_on_new_failure(self):
        g=self.gate
        g.limits['last_archive_failure_by_node']={'node2':0}
        row=self.row()
        for now in (200,260):
            with self.assertRaises(g.AwaitingWalRecovery):g.wal_recovery('node2',row,now)
        row.update(archived_count=11,last_archive=319)
        g.wal_recovery('node2',row,320)
        row['pending_segments']=1
        g.wal_recovery('node2',row,325)
        row['pending_segments']=0
        row['failed_count']=2
        with self.assertRaises(g.AwaitingWalRecovery):g.wal_recovery('node2',row,330)
        row.update(pending_segments=1)
        with self.assertRaises(g.GateFailure):g.wal_recovery('node2',row,390)
        row.update(pending_segments=0,archived_count=12)
        with self.assertRaises(g.AwaitingWalRecovery):g.wal_recovery('node2',row,600)

    def test_failure_without_success_missing_identity_and_epoch_change_refuse(self):
        g=self.gate
        g.limits['last_archive_failure_by_node']={'node2':0}
        for change in (dict(last_archive=99),dict(failed_count=None),dict(stats_reset=None)):
            with self.assertRaises(g.GateFailure):g.wal_recovery('node2',dict(self.row(),**change),200)
        for field in ('container_id','postmaster_start','stats_reset','primary'):
            row=self.row()
            state=self.root/'receipts/wal-recovery.json'
            if state.exists():state.unlink()
            with self.assertRaises(g.AwaitingWalRecovery):g.wal_recovery('node2',row,200)
            row['archived_count']=11
            node='node2'
            if field=='primary':
                node='node1';g.limits['last_archive_failure_by_node'][node]=0
            else:row[field]='new'
            with self.assertRaises(g.AwaitingWalRecovery):g.wal_recovery(node,row,320)

    def test_unrelated_failed_gate_invalidates_recovery_evidence(self):
        g=self.gate;g.limits['last_archive_failure_by_node']={'node2':0}
        with self.assertRaises(g.AwaitingWalRecovery):g.wal_recovery('node2',self.row(),200)
        with contextlib.redirect_stderr(io.StringIO()):
            g.record_failure(g.GateFailure('disk reserve exhausted'))
        self.assertFalse((self.root/'receipts/wal-recovery.json').exists())
