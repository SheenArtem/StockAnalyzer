"""Offline manifest, deployment latency and retry guard regressions."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import zipfile

import delivery
import journal
import recovery
import test_batches
from policy import Blocked


class Delivery(unittest.TestCase):
    def test_only_url_session_can_change(self):
        original = b'\xef\xbb\xbfID,URL,note\r\nA,https://domain.invalid/abc;jsessionid=test?x=1,"a,b"\r\n'
        clean, info = delivery.clean_manifest(original)
        self.assertEqual(clean, original.replace(b";jsessionid=test", b""))
        self.assertEqual(info["changed"], [2])
        for other in (original.replace(b"URL", b"note"), original.replace(b"?x=", b"?token=")):
            with self.assertRaises(Blocked):
                delivery.clean_manifest(other)

    def test_one_byte_drift_rejected_even_when_archive_is_internally_consistent(self):
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder)/"source.csv"
            source.write_bytes(b"ID,URL\r\nB,https://domain.invalid/\r\n")
            package = Path(folder)/"test.zip"
            for url in (source.read_bytes(), source.read_bytes().replace(b"B,",b"C,")):
                with zipfile.ZipFile(package, "w")as z:
                    z.writestr("sources.csv", url)
                    z.writestr("SHA256SUMS.txt", hashlib.sha256(url).hexdigest()+"  sources.csv\n")
                if url == source.read_bytes():
                    self.assertEqual(delivery.bundle(package, source)["entries"], 2)
                else:
                    with self.assertRaises(Blocked):
                        delivery.bundle(package, source)

    def _receipts(self, ticker):
        d5 = dict(ok=True, rid="report", row=dict(report_id="report", ticker=ticker),
                  files={"report.html": "1"*64, "report.pdf": "2"*64})
        remote = {"cta/"+k:d for k,d in d5["files"].items()}
        pushed = dict(commit="a"*40, remote=remote, paths=list(remote)+["index.html"], index="3"*64)
        public = dict(verified=True, commit=pushed["commit"], rows=[
            dict(path=k, url=delivery.HOST+k, h=d, status=200, ok=True, correct=True)
            for k,d in {**remote, "":pushed["index"]}.items()])
        return d5, pushed, public

    def test_publication_accepts_untracked_ticker(self):
        d5, pushed, public = self._receipts("6531")
        self.assertEqual(delivery.publication(d5, pushed, public), "本機、遠端及公開讀回紀錄一致")

    def test_publication_requires_nonblank_ticker_string(self):
        for ticker in ("", " \t\n", None, 6531):
            with self.subTest(ticker=ticker), self.assertRaises(Blocked):
                delivery.publication(*self._receipts(ticker))

    def test_late_site_not_duplicate_publish(self):
        d5, pushed, public = self._receipts("AVGO")
        self.assertIn("一致", delivery.publication(d5, pushed, public))
        self.assertIn("不重推", delivery.publication(d5, pushed))
        for patch_row in [dict(status=404), dict(h="4"*64), dict(url=delivery.HOST+"?query")]:
            a = json.loads(json.dumps(public))
            a["rows"][0].update(patch_row)
            self.assertIn("不重推", delivery.publication(d5, pushed, a))
        pushed["paths"].append("report.xlsx")
        with self.assertRaises(Blocked):
            delivery.publication(d5, pushed, public)


class History(unittest.TestCase):
    setUp = test_batches.Batches.setUp
    fake = test_batches.Batches.fake
    run_batch = test_batches.Batches.run_batch
    make_review = test_batches.Batches.make_review

    def test_old_failure_preserved_but_not_queued(self):
        self.run_batch("blind")
        for name in ("events.md", "matrix.md"):
            (self.root/"GOOG-blind"/name).write_text("private-user-history")
        self.run_batch("matrix")
        a = self.make_review()
        self.run_batch("prepare", revision=1)
        self.inject["G"] = dict(status="failed", error="unexpected_tool")
        self.run_batch("audit", revision=1)
        seal = a/"G/try-0001/seal.json"
        before = journal.digest(seal)
        self.assertEqual(len(recovery.inventory(self.runs)), 1)
        for suffix in (".checks.json", ".facts.md"):
            (self.root/("GOOG-audit-002"+suffix)).write_bytes(a.with_suffix(suffix).read_bytes())
        self.inject.clear()
        self.run_batch("prepare", revision=2)
        self.run_batch("audit", revision=2)
        self.assertFalse(recovery.inventory(self.runs))
        with self.assertRaises(Blocked):
            self.run_batch("audit", revision=1, retry=True)
        self.assertEqual(journal.digest(seal), before)

    def test_no_resend_incomplete_attempt(self):
        self.run_batch()
        detached = self.root/"daily/US/try-0001/seal.json"
        detached.unlink()
        with self.assertRaises(Blocked):
            self.run_batch(retry=True)
        self.assertEqual(recovery.inventory(self.runs)[0]["pending"]["US"]["status"], "unsealed")
        self.assertEqual(len(self.calls), 4)

    def test_explicit_long_delay_applies_to_manual_resume(self):
        self.inject["LAW"] = dict(status="failed", error="provider_error", retry_after_seconds=500)
        self.run_batch()
        count = len(self.calls)
        self.inject.clear()
        with self.assertRaises(Blocked):
            self.run_batch(retry=True)
        self.assertEqual(len(self.calls), count)
