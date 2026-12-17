"""離線驗證額度讀值格式。只使用模擬的程序回應。"""
from datetime import datetime, timedelta, timezone
from io import BytesIO
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import quota


NOW = datetime(2026, 12, 16, tzinfo=timezone.utc)
RESET = NOW + timedelta(days=3)


def orca(provider="claude"):
    return {"provider": provider, "updatedAt": int(NOW.timestamp() * 1000), "status": "ok",
            "usageMetadata": {"readingAccount": {"runtime": "host", "accountId": None}},
            "session": {"usedPercent": 12.5, "resetsAt": int((NOW.timestamp() + 600) * 1000)},
            "weekly": {"usedPercent": 48, "resetsAt": int(RESET.timestamp() * 1000)},
            "extraUsage": {"isEnabled": False}}


def event(**kwargs):
    return quota.normalize_claude_event({"type": "rate_limit_event", "rate_limit_info": kwargs})


class QuotaTests(unittest.TestCase):
    def test_verified_host_only(self):
        row = orca()
        got = quota._orca(row, "claude", NOW)
        self.assertEqual(got["status"], "ok")
        self.assertFalse(got["overage_enabled"])
        self.assertEqual(got["windows"][0]["minutes"], 300)
        self.assertEqual(got["windows"][1], {"name": "weekly", "used_pct": 48.0,
                                            "minutes": 10080, "reset_at": RESET.isoformat()})
        for source in ({}, {"runtime": "host"}, {"runtime": "other", "accountId": None},
                       {"runtime": "host", "accountId": "other"}):
            row["usageMetadata"]["readingAccount"] = source
            got = quota._orca(row, "claude", NOW)
            self.assertEqual(got["status"], "unknown")
            self.assertEqual(got["windows"], [])

    def test_stale_and_invalid_samples(self):
        row = orca()
        self.assertEqual(quota._orca(row, "claude", NOW + timedelta(hours=1))["status"], "stale")
        self.assertEqual(quota._orca(row, "codex", NOW)["status"], "unknown")
        for pct in (True, -1, None, "5", 101, float("nan")):
            row["session"]["usedPercent"] = pct
            self.assertEqual(quota._orca(row, "claude", NOW)["status"], "unknown")
        row = orca()
        row["usageMetadata"]["failureKind"] = "stale-token"
        got = quota._orca(row, "claude", NOW)
        self.assertEqual((got["status"], got["reason"], got["windows"]), ("stale", "stale_auth", []))

    def test_codex_scoped_limits_and_expiry(self):
        bucket = {"primary": {"usedPercent": 63, "windowDurationMins": 300},
                  "secondary": {"usedPercent": 100, "windowDurationMins": 10080,
                                "resetsAt": int(RESET.timestamp())}}
        response = {"rateLimits": {"limitId": "other"}, "rateLimitsByLimitId": {"codex": bucket}}
        got = quota._codex(response, NOW)
        self.assertEqual([x["name"] for x in got["windows"]], ["session", "weekly"])
        self.assertEqual((got["status"], got["retry_at"]), ("limited", RESET.isoformat()))
        self.assertEqual(quota._codex(response, RESET)["status"], "stale")
        self.assertEqual(quota._codex({"rateLimits": {"limitId": "other"}}, NOW)["status"], "unknown")

    def test_claude_missing_or_invalid_data(self):
        self.assertIsNone(quota.normalize_claude_event({"type": "result"}))
        for extra in ({}, {"utilization": 70}, {"utilization": .1, "resetsAt": "bad"}):
            self.assertEqual(event(status="allowed", **extra)["status"], "unknown")
        self.assertEqual(event(status="allowed", utilization=.1, resets_at=1)["status"], "stale")
        got = event(status="allowed_warning", utilization=.88, rateLimitType="five_hour")
        self.assertEqual(got["windows"][0], {"minutes": 300, "name": "session",
                                            "used_pct": 88., "reset_at": None})

    def test_claude_stop_conditions(self):
        for signal in ({"status": "rejected"}, {"errorCode": "credits_required"},
                       {"isUsingOverage": True}, {"is_using_overage": True},
                       {"rate_limit_type": "overage"}, {"status": "allowed", "utilization": 1}):
            self.assertEqual(event(**signal)["status"], "limited")
        self.assertTrue(event(overage_status="allowed")["overage_enabled"])

    def test_rpc_never_starts_a_turn(self):
        child = SimpleNamespace(stdin=BytesIO(), stdout=BytesIO(
            b'{"id":1,"result":{}}\n{"method":"notification"}\n{"id":2,"result":{"rateLimits":{}}}\n'))
        self.assertEqual(quota._rpc(child), {"rateLimits": {}})
        methods = [json.loads(x)["method"] for x in child.stdin.getvalue().splitlines()]
        self.assertEqual(methods, ["initialize", "initialized", "account/rateLimits/read"])

    def test_snapshot_prefers_live_but_never_returns_raw_payload(self):
        host = {"codex": orca("codex"), "claude": orca()}
        host["claude"]["private"] = "opaque"
        live = {"rateLimits": {"primary": {"usedPercent": 5, "windowDurationMins": 300}}}
        with patch.object(quota, "datetime", wraps=datetime) as dt, \
                patch.object(quota, "resolve_codex", return_value="codex"), \
                patch.object(quota.shutil, "which", return_value="orca"), \
                patch.object(quota, "_read", side_effect=[host, live, host, {}]) as reader:
            dt.now.return_value = NOW
            got = quota.snapshot()
            self.assertEqual(reader.call_args_list[0].args[0], ["orca", "account", "list", "--json"])
            self.assertEqual(got["codex"]["windows"][0]["used_pct"], 5.)
            self.assertNotIn("opaque", json.dumps(got))
            self.assertEqual(quota.snapshot()["codex"]["source"], quota.ORCA)


if __name__ == "__main__":
    unittest.main()
