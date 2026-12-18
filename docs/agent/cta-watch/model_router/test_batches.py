"""Offline CTA integration tests. No ORCA, account, or worker subprocess may start."""
import argparse
import json
import copy
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import journal
import policy
import route
import slots
from test_router import models, quota

RUN = "20261212T234833Z-ET1845"


class Batches(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)
        self.runs = self.path / "runs"
        self.root = self.runs / RUN / "routing"
        self.quota = quota()
        self.picks, _ = policy.catalog(models())
        self.calls = []
        self.inject = {}
        self.sync = mock.Mock(return_value={"verified": True})
        for p in (
            mock.patch.object(route, "RUNS", self.runs),
            mock.patch.object(slots, "HERE", self.path),
            mock.patch.object(slots, "discover", return_value=(self.picks, [])),
            mock.patch.object(slots, "jobs", return_value={k: {} for k in slots.SLOTS}),
            mock.patch.object(slots, "validate", return_value="gpt-6.3-astra"),
            mock.patch.object(slots, "sync", self.sync),
            mock.patch.object(slots.subprocess, "Popen", side_effect=AssertionError("real command")),
            mock.patch.object(route.quota, "snapshot", side_effect=lambda: copy.deepcopy(self.quota)),
            mock.patch.object(journal.worker, "run_worker", side_effect=self.fake),
        ):
            p.start()
            self.addCleanup(p.stop)

    def fake(self, **spec):
        out = spec["directory"]
        role = out.parent.name
        self.calls.append((role, spec["provider"], spec["model"]))
        self.assertFalse(journal.worker._PRIVATE.search(spec["prompt"]))
        self.assertNotIn("private-user-history", spec["prompt"])
        self.assertNotIn(RUN, spec["prompt"])
        (out / "scope.txt").write_text(spec["prompt"], encoding="utf-8")
        answer = "public finding"
        if "CTA-END-" in spec["prompt"] and not getattr(self, "cut", False):
            last = next(t for t in reversed(spec["prompt"].splitlines()) if t.startswith("HQ0"))
            answer += "\n" + " ".join(last.split()[:2]) + " " + spec["prompt"].splitlines()[-1]
        (out / "record.md").write_text(answer, encoding="utf-8")
        term = json.dumps(dict(tool="web_search", type="search", query="public 2027"))
        slots.write(out / "queries.json", [["2026-12-12T02:20:27+00:00", term]])
        info = dict(status="ok", query_count=1, observed_model=spec["model"],
                    usage=dict(input_tokens=23, cached_input_tokens=8, output_tokens=9))
        info.update(self.inject.get(role, {}))
        return info

    def run_batch(self, phase="daily", **kwargs):
        args = dict(run=RUN, phase=phase, ticker="GOOG" if phase != "daily" else None,
                    since="2026-12-10T11:00:00-05:00", execute=True, retry=False, revision=None)
        args.update(kwargs)
        return route.launch(argparse.Namespace(**args))

    def test_preview_does_not_write_or_call(self):
        plan = self.run_batch(execute=False)
        self.assertEqual(plan["families"], dict(US="sol", TW="sonnet", LAW="astra", MACRO="fable"))
        self.assertEqual(plan["codex_planned"], .5)
        self.assertEqual(list(self.path.iterdir()), [])
        self.assertFalse(self.calls)

    def test_paths_and_scopes(self):
        for run in ("..", "20261211T234833Z-ET1845/..", "20261212T234833Z-TW2374"):
            with self.assertRaises(policy.Blocked):
                self.run_batch(run=run)
        with self.assertRaises(policy.Blocked):
            self.run_batch("blind", ticker="GOOGL")
        with self.assertRaises(policy.Blocked):
            self.run_batch("blind", since="2026-12-04")
        self.assertFalse(self.calls)

    def test_exclusive_lock(self):
        with slots.exclusive():
            with self.assertRaises(policy.Blocked):
                with slots.exclusive():
                    self.fail("nested batch")
        with slots.exclusive():
            pass

    def test_timezones(self):
        self.assertIn("-04:00", route.times("2026-07-07T00:00:00Z"))
        self.assertIn("-05:00", route.times("2026-12-07T00:00:00Z"))
        self.assertIn("+08:00", route.times("2026-12-07T00:00:00Z"))

    def test_balance_switches_only_work_that_can_move(self):
        self.quota = quota(42, 31)
        p = self.run_batch(execute=False)
        self.assertLess(p["codex_planned"], .5)
        self.assertEqual(p["families"]["LAW"], "astra")
        self.quota = quota(10, 60)
        p = self.run_batch(execute=False)
        self.assertGreater(p["codex_planned"], .5)
        self.assertEqual(p["families"]["MACRO"], "fable")
        self.quota["claude"]["windows"].append(dict(used_pct=92, name="session", minutes=300))
        self.quota["codex"]["windows"].append(dict(used_pct=10, name="session", minutes=300))
        self.assertEqual(self.run_batch(execute=False)["balance"]["basis"], "session")

    def test_resume_and_detect_changes(self):
        first = self.run_batch()
        self.assertFalse(first["pending"])
        self.assertEqual(len(self.calls), 4)
        second = self.run_batch()
        self.assertFalse(second["remaining_before"])
        self.assertEqual(len(self.calls), 4)
        self.assertEqual(first["roles"], second["roles"])
        self.sync.assert_not_called()
        samples, counts, _ = journal.history(self.runs, {}, "daily")
        self.assertEqual(len(samples), 4)
        self.assertEqual(counts, dict(codex=48, claude=48))
        file = self.root / "daily/US/try-0001/record.md"
        file.write_text("different", encoding="utf-8")
        with self.assertRaises(policy.Blocked):
            self.run_batch(retry=True)
        self.assertEqual(len(self.calls), 4)

    def test_no_search_does_not_pass(self):
        self.inject["TW"] = {"query_count": 0}
        result = self.run_batch()
        self.assertIn("TW", result["pending"])
        self.assertEqual(result["roles"]["TW"]["error"], "evidence_or_search_missing")
        self.inject.clear()
        self.assertFalse(self.run_batch(retry=True)["pending"])
        self.assertEqual([p for r, p, _ in self.calls if r == "TW"], ["claude", "claude"])

    def test_quota_hold_across_sessions(self):
        future = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        self.inject["TW"] = {"status": "limited", "live_limits": {"retry_at": future}}
        with self.assertRaises(policy.Blocked):
            self.run_batch()
        n = len(self.calls)
        self.quota["claude"].update(status="stale", windows=[])
        with self.assertRaises(policy.Blocked):
            self.run_batch(run="20261213T144833Z-ET0945")
        self.assertEqual(len(self.calls), n)
        hold = slots.read(self.path / "holds.json")
        hold["claude"]["retry_at"] = "2024-01-01T00:00:00Z"
        slots.write(self.path / "holds.json", hold)
        self.inject.clear()
        with self.assertRaises(policy.Blocked):
            self.run_batch()
        self.assertFalse(self.run_batch(retry=True)["pending"])
        self.assertEqual([p for role, p, _ in self.calls if role == "TW"], ["claude", "claude"])

    def test_overage_stops_before_first_call(self):
        self.quota["claude"]["overage_enabled"] = True
        with self.assertRaises(policy.Blocked):
            self.run_batch()
        self.quota["claude"].update(status="stale", overage_enabled=None)
        with self.assertRaises(policy.Blocked):
            self.run_batch(retry=True)
        self.assertFalse(self.calls)

    def test_unknown_live_reset_is_not_assumed(self):
        self.inject["TW"] = {"status": "limited"}
        with self.assertRaises(policy.Blocked):
            self.run_batch()
        n = len(self.calls)
        with self.assertRaises(policy.Blocked):
            self.run_batch(retry=True)
        self.assertEqual(len(self.calls), n)

    def test_timeout_retry_requires_confirmation(self):
        self.inject["TW"] = {"status": "timeout", "pid": 932}
        self.assertIn("TW", self.run_batch()["pending"])
        self.inject.clear()
        with self.assertRaises(policy.Blocked):
            self.run_batch(retry=True)
        slots.write(self.root / "daily/TW/try-0001/exit-confirmed.json", dict(pid=932, exited=True))
        self.assertFalse(self.run_batch(retry=True)["pending"])

    def test_interruption_requires_matching_record(self):
        self.run_batch()
        out = self.root / "daily/TW/try-0001"
        (out / "seal.json").unlink()
        slots.write(out / "exit-confirmed.json", dict(start_sha256="wrong", exited=True))
        with self.assertRaises(policy.Blocked):
            self.run_batch(retry=True)
        slots.write(out / "exit-confirmed.json", dict(start_sha256=journal.digest(out / "start.json"),
                                                       exited=True))
        self.assertFalse(self.run_batch(retry=True)["pending"])
        self.assertEqual(len(self.calls), 5)
        self.assertEqual(slots.read(out / "seal.json")["error"], "interrupted")

    def test_no_boot_edit_until_new_model_success(self):
        self.picks["astra"]["model"] = "gpt-6.10-astra"
        self.run_batch(execute=False)
        self.sync.assert_not_called()
        self.inject["LAW"] = {"status": "failed"}
        self.run_batch()
        self.sync.assert_not_called()
        self.inject.clear()
        self.run_batch(retry=True)
        self.sync.assert_called_once_with(self.picks["astra"])

    def make_review(self):
        from test_preflight import fixture
        p = self.root / "GOOG-audit-001"
        p.with_suffix(".facts.md").write_text("新的年度申報未改變判斷", encoding="utf-8")
        (self.root.parent / "source.csv").write_text("ID\nS1\n", encoding="utf-8")
        slots.write(p.with_suffix(".checks.json"), fixture())
        return p

    def test_blind_matrix_and_independent_audit(self):
        with self.assertRaises(policy.Blocked):
            self.run_batch("matrix")
        result = self.run_batch("blind")
        self.assertEqual(set(result["roles"]), set("ABCDEFGH"))
        self.assertFalse(result["pending"])
        self.assertEqual(len(self.calls), 8)
        base = self.root / "GOOG-blind"
        with self.assertRaises(policy.Blocked):
            self.run_batch("matrix")
        for file in ("matrix.md", "events.md"):
            (base / file).write_text("private-user-history", encoding="utf-8")
        with self.assertRaises(policy.Blocked):
            self.run_batch("audit", revision=1)
        self.assertTrue(self.run_batch("matrix")["stored"])
        with self.assertRaises(policy.Blocked):
            self.run_batch("audit", revision=1)
        self.make_review()
        draft = self.run_batch("prepare", revision=1)
        self.assertEqual(draft["preflight"]["counts"], dict.fromkeys("ABCDEFGH", 1))
        self.assertEqual(len(self.calls), 8)
        audit = self.run_batch("audit", revision=1)
        self.assertEqual(audit["families"], {"G": "fable"})
        self.assertEqual(len(self.calls), 9)
        (base / "events.md").write_text("edited", encoding="utf-8")
        with self.assertRaises(policy.Blocked):
            self.run_batch("audit", revision=2)


if __name__ == "__main__":
    unittest.main()
