"""Local fixtures only. No live model, quota request, installation or schedule update."""
from datetime import datetime, timezone
from pathlib import Path
import json
import unittest
from unittest.mock import patch

import agy_worker
import evidence
import journal
import preflight
import recovery
import slots
import test_batches
import worker
from policy import Blocked


def fixture():
    grid = []
    for w in (.08, .10, .12):
        for growth in (0., .01, .02):
            cash = 10 * (1 + growth)
            pv = 10 * (1 - (1 + w) ** -5) / w
            ev = pv + cash / (w - growth) / (1 + w) ** 5
            grid.append(dict(wacc=w, growth=growth, terminal=cash, ev=ev, price=(ev-20)/4,
                             required=(100-pv)*(w-growth)*(1+w)**5))
    model = dict(unit="USD millions", spot=20, cash=12, reserve=2, available_cash=10, debt=30,
                 other_net=0, shares=4, cash_source="S1 balance sheet", reserve_basis="test assumption",
                 tax_basis="after-tax flows", share_basis="diluted", terminal_basis="normalized cash flow",
                 earnings=dict(profit=8, shares=4, eps=2, multiple=10, price=20),
                 scenarios=[dict(name="base", flows=[[t, 10] for t in range(1, 6)],
                                 normalized=10, working_capital=0, grid=grid)])
    return dict(sources=[dict(file="source.csv", id="ID")], valuation=model,
                decisions=[dict(kind="event", ids=["S1"], issue="Q01", impact=4, before="前次",
                                after="本次", decision="不改判", reason="金額不變", next="下次財報",
                                public_at="2026-12-11T16:00:00-05:00", taipei="2026-12-12T05:00:00+08:00",
                                anchor="新的年度申報未改變判斷")])


class Arithmetic(unittest.TestCase):
    def test_normalized(self):
        v = fixture()["valuation"]
        self.assertEqual(evidence.check_value(v)["valid"], 9)
        v["scenarios"][0]["grid"][1]["price"] += 1
        with self.assertRaises(Blocked):
            evidence.check_value(v)

    def test_no_missing_bridge(self):
        for k, value in [("cash", 20), ("reserve", 0), ("tax_basis", " "), ("shares", 0),
                         ("spot", float("nan")), ("terminal_basis", "")]:
            v = fixture()["valuation"]
            v[k] = value
            with self.subTest(k=k), self.assertRaises(Blocked):
                evidence.check_value(v)

    def test_invalid_valuation_inputs(self):
        for field in ("required", "ev", "terminal", "wacc", "growth"):
            v = fixture()["valuation"]
            v["scenarios"][0]["grid"][3][field] += .1
            with self.subTest(field=field), self.assertRaises(Blocked):
                evidence.check_value(v)
        v = fixture()["valuation"]
        v["scenarios"][0]["grid"].pop()
        with self.assertRaises(Blocked):
            evidence.check_value(v)

    def test_safe_error_classification(self):
        r = worker._Receipt("codex", "gpt-6.3-astra", True)
        r.event(dict(type="turn.failed", error=dict(status_code=503, message="do-not-persist", retry_after=9)))
        result = r.result(code=1, pid=42)
        self.assertEqual(result["failure_kind"], "unavailable")
        self.assertEqual(result["retry_after_seconds"], 9)
        self.assertNotIn("do-not-persist", json.dumps(result))
        self.assertTrue(recovery.eligible(result))
        for key, value in [("failure_kind", "unknown"), ("progress", "response"), ("query_count", 2),
                           ("usage", {"input_tokens": 30}), ("status", "timeout"), ("pid", None),
                           ("returncode", None), ("retry_after_seconds", 31), ("incomplete_files", True)]:
            with self.subTest(key=key):
                self.assertFalse(recovery.eligible({**result, key: value}))
        r.event(dict(type="turn.failed", error=dict(status_code=429)))
        self.assertEqual(r.result(code=1, pid=42)["status"], "limited")

    def test_scope_includes_tool_instructions_and_wire_bytes(self):
        scope = worker.prompt_scope("agy", "TEST-CONTENT", True)
        self.assertEqual(scope.count(agy_worker._ONLY_SEARCH), 2)
        self.assertEqual(json.loads(worker.wire_text("agy", scope))["message"]["content"], scope)
        self.assertTrue(preflight.size("中"*60000, "agy")["warning"])
        self.assertEqual(preflight.size("TEST-CONTENT", "agy")["scope_bytes"], len(scope.encode()))

    def test_dst(self):
        friday = datetime.fromisoformat("2026-07-10T23:00:00+00:00")
        self.assertEqual(recovery.next_check(friday), "2026-07-12T06:45:00+08:00")
        self.assertEqual(recovery.next_check(datetime.fromisoformat("2026-12-18T12:00:00Z")),
                         "2026-12-18T22:45:00+08:00")


class Integration(unittest.TestCase):
    setUp = test_batches.Batches.setUp
    fake = test_batches.Batches.fake
    run_batch = test_batches.Batches.run_batch
    make_review = test_batches.Batches.make_review

    def prepare(self):
        self.run_batch("blind")
        for f in ("events.md", "matrix.md"):
            (self.root/"GOOG-blind"/f).write_text("private-user-history", encoding="utf8")
        self.run_batch("matrix")
        return self.make_review()

    def test_guided_example(self):
        path = self.prepare()
        doc = Path(__file__).with_name("preflight.md").read_text(encoding="utf8")
        config = json.loads(doc.split("```json")[1].split("```")[0])
        slots.write(path.with_suffix(".checks.json"), config)
        (self.root.parent / "inputs.csv").write_text("ID\nS1\nS2\n")
        out = self.run_batch("prepare", revision=1)
        self.assertEqual(out["preflight"]["valuation"]["valid"], 9)
        self.assertEqual(out["preflight"]["sources"]["sources"], 2)
        result = self.run_batch("audit", revision=1)
        self.assertEqual(result["pending"], [])

    def test_private_text_not_saved(self):
        path = self.prepare()
        with path.with_suffix(".facts.md").open("a", encoding="utf8") as stream:
            stream.write("\n.ai/runs/private")
        with self.assertRaises(Blocked):
            self.run_batch("prepare", revision=1)
        self.assertFalse(path.with_suffix(".public.md").exists())

    def test_prepare_is_local(self):
        p = self.prepare()
        with patch("route.reading", side_effect=AssertionError("live quota")):
            self.run_batch("prepare", revision=1, execute=False)
            self.assertFalse(p.with_suffix(".public.md").exists())
            out = self.run_batch("prepare", revision=1)
            self.assertEqual(out["preflight"]["valuation"]["cells"], 9)
        packet = p.with_suffix(".public.md").read_text(encoding="utf8")
        self.assertNotIn("private-user-history", packet)
        self.assertNotIn("source.csv", packet)
        self.assertEqual(packet.count(out["preflight"]["marker"]), 1)
        self.assertIn("CQ001 20261212T022027.000000Z", packet)
        self.assertEqual(len(self.calls), 8)

    def test_reject_duplicate_or_tamper(self):
        p = self.prepare()
        self.run_batch("prepare", revision=1)
        path = p.with_suffix(".public.md")
        path.write_text(path.read_text(encoding="utf8").replace("HQ001 ", "AQ001 "), encoding="utf8")
        with self.assertRaises(Blocked):
            self.run_batch("audit", revision=1)
        self.assertEqual(len(self.calls), 8)

    def test_truncated_return_cannot_pass(self):
        self.prepare()
        self.run_batch("prepare", revision=1)
        self.cut = True
        r = self.run_batch("audit", revision=1)
        self.assertEqual(r["roles"]["G"]["error"], "audit_tail_unverified")
        self.assertEqual(r["pending"], ["G"])
        self.assertEqual(len(self.calls), 9)

    def test_missing_source_or_time(self):
        p = self.prepare()
        file = self.root.parent/"source.csv"
        file.write_text("ID\nS1\nS2\n")
        with self.assertRaisesRegex(Blocked, "1 項來源"):
            self.run_batch("prepare", revision=1)
        file.write_text("ID\nS1\n")
        for k, bad in [("anchor", "並不存在於正文的判讀"), ("taipei", "2026-12-12T06:00:00+08:00"),
                       ("public_at", "2026-12-12T05:00:00"), ("impact", 6)]:
            control = fixture()
            control["decisions"][0][k] = bad
            slots.write(p.with_suffix(".checks.json"), control)
            with self.subTest(key=k), self.assertRaises(Blocked):
                self.run_batch("prepare", revision=1)
        self.assertFalse(p.with_suffix(".public.md").exists())

    def test_tampered_source_does_not_go_out(self):
        self.prepare()
        self.run_batch("prepare", revision=1)
        (self.root.parent/"source.csv").write_bytes(b"ID,amount\nS1,4\n")
        with self.assertRaises(Blocked):
            self.run_batch("audit", revision=1)
        self.assertEqual(len(self.calls), 8)

    def test_oversize_warning(self):
        p = self.prepare()
        with p.with_suffix(".facts.md").open("a", encoding="utf8") as fp:
            fp.write("額"*61000)
        result = self.run_batch("prepare", revision=1)
        self.assertTrue(result["providers"]["agy"]["warning"])
        with self.assertRaises(Blocked):
            self.run_batch("audit", revision=1)
        self.assertEqual(len(self.calls), 8)

    def provider_fixture(self, *, partial=False, repeat=False):
        self.quota["codex"]["observed_at"] = datetime.now(timezone.utc).isoformat()
        def fake(**spec):
            info = self.fake(**spec)
            if spec["directory"].parent.name != "A" or (spec["directory"].name != "try-0001" and not repeat):
                return info
            (spec["directory"]/"record.md").unlink()
            if not partial:
                slots.write(spec["directory"]/"queries.json", [])
            return dict(status="failed", error="provider_error", failure_kind="unavailable",
                        progress="public_search" if partial else "no_work_observed",
                        query_count=1 if partial else 0, pid=42, returncode=1, usage={})
        journal.worker.run_worker.side_effect = fake

    @patch("recovery.time.sleep")
    def test_same_role_only_once(self, pause):
        self.provider_fixture()
        r = self.run_batch("blind")
        self.assertEqual(r["pending"], [])
        self.assertEqual(len(self.calls), 9)
        self.assertEqual(next(x for x in self.calls if x[0] == "A"), self.calls[-1])
        pause.assert_called_once()
        self.run_batch("blind")
        self.assertEqual(len(self.calls), 9)
        self.assertTrue((self.root/"GOOG-blind/automatic-retry.json").exists())

    @patch("recovery.time.sleep")
    def test_short_retry_after_resumes_untouched_queue(self, pause):
        self.provider_fixture()
        original = journal.worker.run_worker.side_effect
        def delayed(**spec):
            result = original(**spec)
            if result.get("failure_kind"):
                result["retry_after_seconds"] = 6
            return result
        journal.worker.run_worker.side_effect = delayed
        # No actual wait in offline tests. Use a simulated seal timestamp after the delay.
        real_latest = journal.latest
        def aged(batch, role):
            folder, seal = real_latest(batch, role)
            if seal and seal.get("retry_after_seconds"):
                seal["end"] = "2026-01-01T00:00:00+00:00"
            return folder, seal
        with patch("journal.latest", side_effect=aged):
            result = self.run_batch("blind")
        pause.assert_called_once_with(6)
        self.assertFalse(result["pending"])
        self.assertEqual(len(self.calls), 9)

    @patch("recovery.time.sleep")
    def test_repeated_failure_is_bounded(self, pause):
        self.provider_fixture(repeat=True)
        r = self.run_batch("blind")
        self.assertEqual(r["pending"], ["A"])
        self.assertEqual(len(self.calls), 9)
        self.assertEqual(len(recovery.inventory(self.runs)), 1)
        self.assertEqual(slots.read(self.root/"GOOG-blind/recovery.json")["pending"]["A"]["attempts"], 2)

    def test_no_auto_replay_on_stale_reading(self):
        self.provider_fixture()
        self.quota["codex"]["observed_at"] = "2020-01-01T00:00:00+00:00"
        with patch("recovery.time.sleep"):
            first = self.run_batch("blind")
        self.assertEqual(first["pending"], ["A"])
        self.assertEqual(len(self.calls), 8)

    def test_partial_cost_no_automatic_retry(self):
        self.provider_fixture(partial=True)
        r = self.run_batch("blind")
        self.assertEqual(r["pending"], ["A"])
        self.assertEqual(len(self.calls), 8)
        self.assertEqual(set(x[0]for x in self.calls), set("ABCDEFGH"))

    def test_hold_created_while_waiting(self):
        self.provider_fixture()
        def hold(_):
            self.quota["codex"]["status"] = "limited"
        with patch("recovery.time.sleep", side_effect=hold), self.assertRaises(Blocked):
            self.run_batch("blind")
        self.assertEqual(len(self.calls), 8)
        self.assertIn("codex", slots.read(self.path/"holds.json"))
        self.assertTrue((self.root/"GOOG-blind/recovery.json").exists())
