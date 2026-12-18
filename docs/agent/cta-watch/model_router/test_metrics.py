"""Offline regression tests. Reuse the isolated fake workers and quota snapshots."""
from contextlib import redirect_stdout, redirect_stderr
import csv
import io
import sys
import unittest
from unittest.mock import patch

import delivery
import journal
import metrics
import metrics_view
import route
import slots
import test_batches
import test_preflight


class Metrics(unittest.TestCase):
    setUp = test_batches.Batches.setUp
    fake = test_batches.Batches.fake
    run_batch = test_batches.Batches.run_batch
    make_review = test_batches.Batches.make_review
    prepare = test_preflight.Integration.prepare
    provider_fixture = test_preflight.Integration.provider_fixture

    def cases(self):
        return metrics.collect(self.runs)["cases"]

    def test_no_overlap_or_cross_revision(self):
        def row(role, n, start, end, status="ok", batch="blind"):
            return dict(start=start, end=end, role=role, batch=batch, status=status, attempt=n)
        values = [row("A", 1, 0, 10, "failed"), row("B", 1, 1, 11, "failed"),
                  row("C", 1, 13, 17), row("A", 2, 20, 23), row("B", 2, 22, 25),
                  row("G", 1, 30, 31, "failed", "review1"), row("G", 1, 50, 52, batch="review2")]
        result = metrics.timing(values)
        self.assertEqual((result["wait"], result["longest"], result["active"]), (5, 3, 23))
        self.assertEqual(metrics.timing(values[:2])["wait"], 0)
        self.assertEqual(metrics.taipei(metrics.second("2026-12-18T16:01:00Z")), "2026-12-19T00:01:00+08:00")

    def test_automatic_retry_no_free_usage_guess(self):
        self.provider_fixture()
        with patch("recovery.time.sleep"):
            self.run_batch("blind")
        c, = self.cases()
        self.assertEqual((c["failures"], c["automatic"], c["attempts"], c["missing"]), (1, 1, 9, 1))
        self.assertIsNone(next(m for m in c["models"] if m["failed_missing"])["failed_work"])
        self.assertEqual(c["period"], "自動追蹤")

    def test_incomplete_and_tampered_are_not_success(self):
        self.run_batch()
        (self.root / "daily/US/try-0001/seal.json").unlink()
        (self.root / "daily/TW/try-0001/record.md").write_text("drift")
        c, = self.cases()
        self.assertEqual(c["status"], "回執待核")
        self.assertEqual((c["attempts"], len(c["issues"]), c["failures"]), (2, 2, 0))

    def test_review_codes_and_labels_only(self):
        path = self.path/"record.md"
        for text in ("退件歷史", "CTA-REVIEW RETURN invalid", "CTA-REVIEW ACCEPT\nCTA-REVIEW RETURN data"):
            path.write_text(text, encoding="utf8")
            self.assertEqual(metrics.review(self.path, "a", {})[0], "待核")
        path.write_text("CTA-REVIEW RETURN source,timing", encoding="utf8")
        self.assertEqual(metrics.review(self.path, "a", {}), ("退件（G）", "原件缺漏或錯引、日期或時點"))
        self.assertEqual(metrics.review(self.path, "a", {"a": ["data"]}), ("退件（回查）", "數據口徑"))
        self.assertEqual(metrics.review(self.path, "a", {"b": ["version"]})[0], "退件（G）")

    def test_audit_is_not_an_approval_and_no_private_content(self):
        self.run_batch()
        p = self.prepare()
        self.run_batch("prepare", revision=1)
        self.assertIn("CTA-REVIEW", p.with_suffix(".public.md").read_text(encoding="utf8"))
        self.run_batch("audit", revision=1)
        (self.root / "OTHER-blind").mkdir()
        by_ticker = {c["ticker"]: c for c in self.cases()}
        formal, daily = by_ticker["GOOG"], by_ticker["daily"]
        self.assertEqual(daily["attempts"], 4)
        self.assertEqual((formal["returns"], formal["unclassified"], formal["attempts"]), (0, 1, 9))
        self.assertEqual(formal["status"], "研究待續")
        self.assertEqual(formal["issues"], [])
        page = metrics_view.render(metrics.collect(self.runs))
        for token in ("private-user-history", "public finding", "CTA-END-", "public 2027", "OTHER-blind"):
            self.assertNotIn(token, page)

    def test_old_review_packet_stays_byte_identical(self):
        p = self.prepare()
        self.run_batch("prepare", revision=1)
        text = p.with_suffix(".public.md")
        receipt = p.with_suffix(".preflight.json")
        old = slots.read(receipt)
        del old["review_format"]
        public = text.read_text(encoding="utf8")
        original = public[public.index("請在回覆中逐字列出"):]
        text.write_bytes(original.encode())
        old["public_sha256"] = slots.sha(original)
        slots.write(receipt, old)
        self.run_batch("audit", revision=1)
        self.assertEqual(text.read_bytes(), original.encode())
        self.assertEqual(slots.read(receipt), old)

    def test_same_run_distinct_tickers_and_bad_delivery(self):
        self.prepare()
        self.run_batch("prepare", revision=1)
        self.run_batch("audit", revision=1)
        self.run_batch("blind", ticker="2374")
        r = self.root.parent/"review"
        s = self.root.parent/"sa"
        proof = self.root/"GOOG-audit-001/G/try-0001/record.md"
        slots.write(r/"approved.json", dict(batch="GOOG-audit-001", grade="B", decision="B",
                                              sha=journal.digest(proof)))
        d5 = dict(ok=True, rid="report", row=dict(report_id="report", ticker="GOOG"),
                  files={"report.html": "1"*64, "report.pdf": "2"*64}, checkedTW=slots.now())
        slots.write(r/"D5.json", d5)
        tw, us = self.cases()
        self.assertEqual((tw["status"], us["status"]), ("研究待續", "待遠端讀回"))
        remote = {"cta/"+k:v for k,v in d5["files"].items()}
        pushed = dict(commit="a"*40, remote=remote, paths=list(remote), index="3"*64, time=slots.now())
        slots.write(s/"pushed.json", pushed)
        self.assertEqual(self.cases()[1]["status"], "待公開讀回")
        public = dict(verified=True, commit=pushed["commit"], when=slots.now(), rows=[
            dict(path=k, url=delivery.HOST+k, h=v, status=200, ok=True, correct=True)
            for k,v in {**remote, "":pushed["index"]}.items()])
        slots.write(s/"public.json", public)
        self.assertEqual(self.cases()[1]["status"], "已公開讀回")
        signed = slots.read(r/"approved.json")
        slots.write(r/"approved.json", dict(signed, decision="C"))
        self.assertEqual(self.cases()[1]["status"], "回執待核")
        slots.write(r/"approved.json", signed)
        public["rows"][0]["h"] = "f"*64
        slots.write(s/"public.json", public)
        self.assertEqual(self.cases()[1]["status"], "回執待核")
        self.assertEqual(self.cases()[0]["status"], "研究待續")

    def test_cli_preview_execute_repeat_and_delivery_refresh(self):
        base = self.path/".ai/cta-watch-us3"
        (base/"model_router").mkdir(parents=True)
        runs = base/"runs"
        stats = base/"reviews/metrics"
        args = ["daily", "--run", test_batches.RUN]
        with patch.object(slots, "HERE", base/"model_router"), patch.object(route, "RUNS", runs), \
             patch.object(slots, "restore", create=True), redirect_stdout(io.StringIO()):
            self.assertEqual(route.main(args), 0)
            self.assertFalse(stats.exists())
            for _ in range(2):
                self.assertEqual(route.main(args+["--execute"]), 0)
                self.assertEqual(slots.read(stats/"summary.json")["cases"][0]["attempts"], 4)
            self.assertEqual(len(self.calls), 4)
            d5 = runs/test_batches.RUN/"case/D5.json"
            slots.write(d5, dict(rid="x", ok=True, row=dict(report_id="x",ticker="AVGO")))
            (stats/"index.html").unlink()
            with patch.object(sys, "argv", ["delivery.py", "--d5", str(d5)]):
                self.assertEqual(delivery.main(), 2)
            self.assertTrue((stats/"index.html").is_file())
            with (stats/"attempts.csv").open(encoding="utf-8-sig", newline="") as f:
                self.assertEqual(len(list(csv.DictReader(f))), 4)
            self.assertEqual(len(self.calls), 4)

    def test_metrics_failure_does_not_retry_or_release(self):
        base = self.path/".ai/cta-watch-us3"
        (base/"model_router").mkdir(parents=True)
        err = io.StringIO()
        with patch.object(slots, "HERE", base/"model_router"), patch.object(route, "RUNS", base/"runs"), \
             patch.object(slots, "restore", create=True), patch("metrics.refresh", side_effect=OSError("test")), \
             redirect_stderr(err), redirect_stdout(io.StringIO()):
            self.assertEqual(route.main(["daily", "--run", test_batches.RUN, "--execute"]), 0)
            self.assertIn("統計未更新", err.getvalue())
            self.assertEqual(len(self.calls), 4)
        with self.assertRaises(ValueError):
            metrics.refresh(self.runs, write=True)
