"""Synthetic usage windows only. No provider calls."""

from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from io import StringIO
import json
import subprocess
import sys
import unittest
from unittest.mock import patch

from tools import model_quota as quota


NOW = datetime(2026, 12, 24, 7, tzinfo=timezone.utc)


def at(**delta):
    return int((NOW + timedelta(**delta)).timestamp() * 1000)


def account(name):
    return {
        "provider": name, "status": "ok", "updatedAt": at(),
        "usageMetadata": {"readingAccount": {"runtime": "host", "accountId": None}},
        "weekly": {"windowMinutes": 10080, "usedPercent": 45, "resetsAt": at(days=4)},
        "session": {"windowMinutes": 300, "usedPercent": 0, "resetsAt": at(hours=1)},
    }


def gemini(week=55, short=100):
    return (f"Gemini Models\tWeekly Limit Remaining\t{week}%\t2026-12-28T07:00:00Z\n"
            f"Gemini Models\tFive Hour Limit Remaining\t{short}%\t2026-12-24T08:00:00Z\n")


class Quota(unittest.TestCase):
    def setUp(self):
        self.limits = {key: account(key) for key in ("claude", "codex")}
        self.gem = gemini()
        clock = self.enterContext(patch.object(quota, "datetime", wraps=datetime))
        clock.now.return_value = NOW
        self.query = self.enterContext(patch.object(quota, "_query", side_effect=self.read))

    def read(self, *args):
        if args == ("orca", "account", "list", "--json"):
            return json.dumps({"result": {"rateLimits": self.limits}, "private": "not-for-output"})
        self.assertEqual(args, ("agy", "usage"))
        return self.gem

    def rows(self, pool=None):
        return quota.snapshot(quota.PROVIDERS, pool)

    def test_weekly_boundary_all_three_then_fresh_reset(self):
        for used in (80, 84.99, 85, 86, 100, 0):
            with self.subTest(used=used):
                for r in self.limits.values():
                    r["weekly"]["usedPercent"] = used
                self.gem = gemini(100 - used)
                rows = self.rows()
                for r in rows.values():
                    self.assertEqual(r["status"], "weekly_stop" if used >= 85 else "available")
                    self.assertEqual(r["share_pct"], 0 if used >= 85 else 33.33)

    def test_short_full_overrides_week_stop_and_near_full_is_not_full(self):
        for used in (99.99, 100):
            for r in self.limits.values():
                r["session"]["usedPercent"] = used
                r["weekly"]["usedPercent"] = 88
            self.gem = gemini(12, 100 - used)
            for r in self.rows().values():
                self.assertEqual(r["status"], "weekly_stop" if used < 100 else "session_takeover")
                self.assertEqual(r["share_pct"], 0)

    def test_full_session_does_not_wait_for_reset_time_or_weekly_data(self):
        self.limits["claude"]["session"].update(usedPercent=100, resetsAt=None)
        del self.limits["claude"]["weekly"]
        self.gem = "Gemini Models\tFive Hour Limit Remaining\t0%\t\n"
        rows = self.rows()
        for name in ("claude", "gemini"):
            self.assertEqual(rows[name]["status"], "session_takeover")
        self.assertEqual(rows["codex"]["share_pct"], 100)

    def test_per_day_headroom_and_five_hour_weight(self):
        self.limits["codex"]["weekly"].update(resetsAt=at(days=2))
        self.limits["claude"]["session"].update(usedPercent=50)
        rows = self.rows()
        self.assertEqual([r["daily_points"] for r in rows.values()], [20, 10, 10])
        self.assertEqual([r["share_pct"] for r in rows.values()], [57.14, 14.29, 28.57])
        self.limits["codex"]["weekly"].update(resetsAt=at(minutes=1))
        self.assertEqual(self.rows()["codex"]["daily_points"], 40)

    def test_one_exhausted_window_and_one_weekly_stop_leave_one_eligible(self):
        self.limits["codex"]["session"]["usedPercent"] = 100
        self.limits["claude"]["weekly"]["usedPercent"] = 85
        rows = self.rows()
        self.assertEqual(rows["codex"]["status"], "session_takeover")
        self.assertEqual(rows["claude"]["status"], "weekly_stop")
        self.assertEqual(rows["gemini"]["share_pct"], 100)
        self.limits["codex"]["session"].update(usedPercent=0, resetsAt=at(minutes=-1))
        self.assertEqual(self.rows()["codex"]["status"], "unknown")
        self.limits["codex"]["session"]["resetsAt"] = at(hours=5)
        self.assertEqual(self.rows()["codex"]["share_pct"], 50)

    def test_native_short_limit_does_not_depend_on_weekly_reset(self):
        self.gem = gemini(20, 0).replace("28T", "22T")
        self.assertEqual(self.rows()["gemini"]["status"], "session_takeover")
        self.gem += gemini().splitlines(keepends=True)[1]
        self.assertEqual(self.rows()["gemini"]["status"], "unknown")

    def test_pool_is_its_own_limit(self):
        r = self.limits["claude"]
        self.assertEqual(self.rows("fableWeekly")["claude"]["status"], "unknown")
        r["fableWeekly"] = dict(r["weekly"], usedPercent=81, resetsAt=at(days=2))
        self.assertEqual(self.rows("fableWeekly")["claude"]["daily_points"], 2)
        r["fableWeekly"]["usedPercent"] = 85
        self.assertEqual(self.rows("fableWeekly")["claude"]["status"], "weekly_stop")
        self.assertEqual(self.rows()["claude"]["status"], "available")
        r["weekly"]["usedPercent"] = 85
        self.assertEqual(self.rows("sonnetWeekly")["claude"]["status"], "weekly_stop")

    def test_known_week_only_plan(self):
        self.limits["codex"]["session"] = None
        self.limits["claude"]["session"] = None
        rows = self.rows()
        self.assertEqual(rows["codex"]["status"], "available")
        self.assertIsNone(rows["codex"]["session"])
        self.assertEqual(rows["claude"]["status"], "unknown")
        del self.limits["codex"]["session"]
        self.assertEqual(self.rows()["codex"]["status"], "unknown")

    def test_untrusted_or_expired_data_cannot_get_work(self):
        for change in (
            {"updatedAt": at(minutes=-11)}, {"updatedAt": at(minutes=3)},
            {"usageMetadata": {"readingAccount": {"runtime": "host", "accountId": "different"}}},
            {"status": "error", "error": "not-for-output"}, {"extraUsage": {"isEnabled": True}},
            {"weekly": None}, {"provider": "codex"},
        ):
            with patch.dict(self.limits["claude"], change):
                result = self.rows()["claude"]
                self.assertEqual(result, {"status": "unknown", "daily_points": None, "share_pct": 0})
        for bad in ({"resetsAt": at()}, {"resetsAt": at(days=8)}, {"resetsAt": None},
                    {"windowMinutes": 60}, {"usedPercent": -1}, {"usedPercent": 101},
                    {"usedPercent": float("nan")}, {"usedPercent": False}):
            with patch.dict(self.limits["codex"]["weekly"], bad):
                self.assertEqual(self.rows()["codex"]["status"], "unknown")

    def test_gemini_uses_only_native_week_and_five_hour(self):
        self.gem = gemini(16, 1) + gemini(0, 0).replace("Gemini Models", "Other Models")
        result = self.rows()["gemini"]
        self.assertEqual(result["weekly"]["used_pct"], 84)
        self.assertEqual(result["session"]["used_pct"], 99)
        for bad in ("", gemini() * 2, gemini(101), gemini().replace("Z", ""),
                    gemini().replace("28T", "22T"), gemini().replace("Weekly", "Other")):
            self.gem = bad
            self.assertEqual(self.rows()["gemini"]["status"], "unknown")

    def test_no_unrequested_commands(self):
        self.assertEqual(list(quota.snapshot(["codex"])), ["codex"])
        self.query.assert_called_once_with("orca", "account", "list", "--json")
        self.query.reset_mock()
        quota.snapshot(["gemini"])
        self.query.assert_called_once_with("agy", "usage")

    def test_orca_unavailable_preserves_verified_gemini(self):
        self.query.side_effect = [OSError("offline"), gemini()]
        rows = self.rows()
        self.assertEqual(rows["gemini"]["share_pct"], 100)
        self.assertEqual(rows["codex"]["status"], "unknown")
        self.assertEqual(rows["claude"]["status"], "unknown")

    def test_cli_reports_partial_failure_without_leaking(self):
        self.query.side_effect = [self.read("orca", "account", "list", "--json"),
                                  subprocess.TimeoutExpired("not-for-output", 30)]
        stream = StringIO()
        with patch.object(sys, "argv", ["model_quota.py", *quota.PROVIDERS]), redirect_stdout(stream):
            self.assertEqual(quota.main(), 2)
        self.assertNotIn("not-for-output", stream.getvalue())
        result = json.loads(stream.getvalue())
        self.assertEqual(result["gemini"]["status"], "unknown")
        self.assertEqual(result["claude"]["share_pct"], 50)


if __name__ == "__main__":
    unittest.main()
