"""Offline lifecycle tests. No real model calls, alerts, quota, schedule, or process changes."""
from contextlib import redirect_stderr
from datetime import datetime, timedelta, timezone
import io
import json
import threading
import unittest
from unittest.mock import patch

import journal
import metrics
import recovery
import slots
import test_batches
import test_preflight
import test_worker
import watchdog
import worker
from policy import Blocked


class Watch(unittest.TestCase):
    setUp = test_batches.Batches.setUp
    fake = test_batches.Batches.fake
    run_batch = test_batches.Batches.run_batch
    make_review = test_batches.Batches.make_review
    prepare = test_preflight.Integration.prepare
    provider_fixture = test_preflight.Integration.provider_fixture

    def test_quiet_is_not_dead_and_never_grants_a_retry(self):
        batch = self.root / "daily"
        f = batch / "US/try-0001"
        t = datetime(2026, 12, 18, 3, 0, tzinfo=timezone.utc)
        slots.write(f / "start.json", dict(started=t.isoformat()))
        m = watchdog.Monitor(batch)
        with patch.object(slots, "now", side_effect=lambda: t.isoformat()), patch("watchdog.notice") as warn:
            tick = m.start(f, t.isoformat())
            tick(153, 2)
            m.publish()
            self.assertEqual(watchdog.active(batch, f, t)["state"], "執行中")
            t += timedelta(seconds=watchdog.SILENT)
            m.publish()
            m.publish()
            warn.assert_called_once()
            self.assertEqual(watchdog.active(batch, f, t)["state"], "長時間無新輸出")
            with self.assertRaises(Blocked):
                journal.latest(batch, "US")
            tick(153, 3)
            m.publish()
            self.assertEqual(watchdog.active(batch, f, t)["queries"], 3)
            t += timedelta(seconds=watchdog.STALE)
            self.assertIn("監測中斷", watchdog.active(batch, f, t)["state"])
            m.finish("US")
            self.assertEqual(watchdog.active(batch, f, t)["status"], "unsealed")
        self.assertFalse(self.calls)

    def test_private_stream_never_in_progress(self):
        batch = self.root/"daily"
        m = watchdog.Monitor(batch)
        f = batch/"TW/try-0001"
        tick = m.start(f, slots.now())
        record = worker._Receipt("codex", test_worker.ASTRA, False)
        result, _, _ = worker._exchange(test_worker.fake_process(test_worker.CODEX_END), "private", record, tick)
        self.assertEqual(result["status"], "ok")
        m.publish()
        state = slots.read(batch/"monitor.json")
        self.assertEqual(set(state["roles"]["TW"]), {"pid", "queries", "attempt", "started", "last_event"})
        self.assertEqual(state["roles"]["TW"]["pid"], 100)
        self.assertNotIn("查核結果", json.dumps(state, ensure_ascii=False))

    def test_monitor_error_not_a_reason_to_resubmit(self):
        with patch("watchdog.slots.write", side_effect=PermissionError), patch("watchdog.notice") as warn:
            m = watchdog.Monitor(self.root/"daily")
            m.start(self.root/"daily/TW/try-0001", slots.now())
            m.finish("TW")
            warn.assert_called_once()
        self.assertFalse(self.calls)

    def test_two_live_queues_and_immediate_failure(self):
        # The failing worker must notify the coordinator while the peer is still running.
        both = threading.Barrier(2, timeout=5)
        saw_warning = threading.Event()
        output = []
        def alert(text):
            output.append(text)
            saw_warning.set()
        def fake(**spec):
            role = spec["directory"].parent.name
            if role in ("US", "TW"):
                spec["progress"](111, 7)
                both.wait()
            if role == "US":
                if not saw_warning.wait(5):
                    raise AssertionError("no alert until peer finished")
                output.append("peer finished")
            return self.fake(**spec)
        self.inject["TW"] = dict(status="failed", error="unexpected_tool")
        journal.worker.run_worker.side_effect = fake
        with patch("watchdog.notice", side_effect=alert), patch.object(watchdog, "POLL", .02):
            self.run_batch()
        self.assertIn("daily/TW", output[0])
        self.assertIn("工具", output[0])
        self.assertEqual(output[1], "peer finished")
        self.assertEqual(slots.read(self.root/"daily/monitor.json")["roles"], {})

    def test_interrupted_before_first_retry_resumes_only_once(self):
        self.provider_fixture()
        with patch("recovery.continue_once", side_effect=Blocked("interruption")), self.assertRaises(Blocked):
            self.run_batch("blind")
        batch = self.root/"GOOG-blind"
        digest = journal.digest(batch/"A/try-0001/seal.json")
        self.assertEqual(len(self.calls), 8)
        with patch("recovery.time.sleep"):
            self.assertFalse(self.run_batch("blind")["pending"])
            self.run_batch("blind")
        self.assertEqual(len(self.calls), 9)
        self.assertEqual(self.calls[-1][0], "A")
        self.assertEqual(journal.digest(batch/"A/try-0001/seal.json"), digest)
        c, = metrics.collect(self.runs)["cases"]
        first = next(r for r in c["rows"] if r["role"] == "A" and r["attempt"] == 1)
        self.assertEqual(first["blocker"], "供應商暫時異常")
        self.assertIsNotNone(first["retry_gap"])
        self.assertEqual(c["automatic"], 1)

    def test_avgo_style_partial_search_stays_open_and_aged(self):
        self.provider_fixture(partial=True)
        self.run_batch("blind")
        batch = self.root/"GOOG-blind"
        _, first = journal.latest(batch, "A")
        later = journal.instant(first["end"]) + timedelta(seconds=19903)
        row = recovery.status(batch, slots.read(batch/"plan.json"), at=later)
        self.assertEqual(row["pending"]["A"]["waiting_seconds"], 19903)
        self.assertIn("已有工作", row["pending"]["A"]["state"])
        with self.assertRaises(Blocked):
            self.run_batch("blind")
        self.assertEqual(len(self.calls), 8)
        self.assertFalse((batch/"automatic-retry.json").exists())
        self.assertFalse(recovery.overview(self.runs)["handoffs"])

    def test_missing_usage_does_not_override_conflicting_query_file(self):
        self.provider_fixture()
        fn = journal.worker.run_worker.side_effect
        def inconsistent(**spec):
            info = fn(**spec)
            if info.get("failure_kind"):
                slots.write(spec["directory"]/"queries.json", [["date", "any"]])
            return info
        journal.worker.run_worker.side_effect = inconsistent
        self.assertEqual(self.run_batch("blind")["pending"], ["A"])
        with self.assertRaises(Blocked):
            self.run_batch("blind")
        self.assertEqual(len(self.calls), 8)

    def test_retry_marker_disallows_resume_after_parent_crash(self):
        self.provider_fixture(repeat=True)
        with patch("recovery.time.sleep"):
            self.run_batch("blind")
        with self.assertRaises(Blocked):
            self.run_batch("blind")
        self.assertEqual(len(self.calls), 9)

    def test_waiting_on_quota_and_reset_times(self):
        deadline = "2026-12-21T02:03:04-05:00"
        self.inject["TW"] = dict(status="limited", error="quota_or_overage",
                                 live_limits=dict(retry_at=deadline, observed_at=slots.now()))
        with self.assertRaises(Blocked):
            self.run_batch()
        c = recovery.overview(self.runs)
        when = "2026-12-21T15:03:04+08:00"
        self.assertEqual(c["batches"][0]["pending"]["TW"]["reset_tw"], when)
        self.assertEqual(c["holds"][0]["reset_tw"], when)
        err = io.StringIO()
        with redirect_stderr(err):
            recovery.announce(c)
        self.assertIn(when, err.getvalue())
        self.assertIn("下場", err.getvalue())
        self.assertNotIn("public finding", err.getvalue())

    def test_interrupted_queued_role_gets_an_alert_without_workers(self):
        self.run_batch()
        # Stand in for a batch interrupted just before a queued role started.
        p = self.root/"daily/TW"
        p.rename(self.path/"detached")
        with patch("watchdog.notice") as warn:
            recovery.announce(recovery.overview(self.runs))
        self.assertIn("未啟動組", warn.call_args.args[0])
        self.assertEqual(len(self.calls), 4)

    def test_waiting_for_review_or_revision(self):
        self.prepare()
        self.assertIn("待核對送審", recovery.overview(self.runs)["handoffs"][0]["state"])
        self.run_batch("prepare", revision=1)
        def fake(**spec):
            info = self.fake(**spec)
            with (spec["directory"]/"record.md").open("a", encoding="utf8") as f:
                f.write("\nCTA-REVIEW RETURN source,timing\n")
            return info
        journal.worker.run_worker.side_effect = fake
        with patch("watchdog.notice") as warn:
            answer = self.run_batch("audit", revision=1)
        self.assertTrue(answer["review_notice"]["needs_review"])
        self.assertIn("退件待補", warn.call_args.args[0])
        self.assertIn("日期或時點", warn.call_args.args[0])
        row, = recovery.overview(self.runs)["handoffs"]
        self.assertIn("待補件", row["state"])
        self.assertEqual(len(self.calls), 9)
        self.assertNotIn("private-user-history", str(row))
