"""純離線。所有程序、模型清單及用量都使用測試替身。"""
import unittest

import policy
import route


def entry(name, levels="high xhigh max ultra"):
    return {"id": name, "efforts": [{"value": x} for x in levels.split()]}


def models():
    rows = {"codex": [entry("gpt-6.3-astra"), entry("gpt-6.2-sol")], "claude": []}
    for name in ("fable", "opus", "sonnet"):
        item = entry("claude-" + name + ("-5-2" if name == "fable" else "-5-5"), "high xhigh max")
        rows["claude"].extend([item, dict(item, id=name, resolvedModel=item["id"])])
    return rows


def quota(a=20, b=20):
    return {k: {"status": "ok", "windows": [{"used_pct": v, "minutes": 10080, "name": "weekly",
                                               "reset_at": None}]}
            for k, v in zip(["codex", "claude"], [a, b])}


class PolicyTests(unittest.TestCase):
    def test_new_versions_avoid_string_sort_preview_and_modes(self):
        m = models()
        m["codex"] += [entry("gpt-6.10-astra"), entry("gpt-6.9-astra"), entry("gpt-7-astra-preview"),
                       entry("gpt-9-sol"), entry("gpt-8-alpha")]
        m["claude"].append(entry("claude-fable-5-10", "max"))
        picks, notes = policy.catalog(m)
        self.assertEqual(picks["astra"]["model"], "gpt-6.10-astra")
        self.assertEqual(picks["fable"]["model"], "claude-fable-5-10")
        self.assertEqual(picks["sol"]["model"], "gpt-9-sol")
        self.assertTrue(notes)
        self.assertEqual(picks["astra"]["effort"], "ultra")

    def test_no_silent_downgrade(self):
        m = models()
        m["codex"].append(entry("gpt-6.4-astra", "high max persistent"))
        with self.assertRaises(policy.Blocked):
            policy.catalog(m)
        with self.assertRaises(policy.Blocked):
            policy.catalog(models(), {"fable": "claude-fable-5-3"})

    def test_balance(self):
        for a,b in [(60,30), (10,75), (30,31)]:
            plan = policy.balance(quota(a,b), {}, {})
            if a > b:
                self.assertLess(plan["codex_share"], .5)
            elif b-a > 10:
                self.assertGreater(plan["codex_share"], .5)
            else:
                self.assertAlmostEqual(plan["codex_share"], .5)
        q = quota(85,10)
        q["claude"].update(status="stale")
        self.assertEqual(policy.balance(q,{}, {})["basis"], "estimated")
        self.assertGreater(policy.balance(q,{}, {"claude": 90, "codex": 10})["codex_share"], .5)
        q["claude"]["status"] = "limited"
        with self.assertRaises(policy.Blocked):
            policy.balance(q,{}, {})

    def test_neutral_and_tiers(self):
        tasks = route.tasks("blind", "GOOG", "2026-12-14T00:00:00Z", "2026-12-15T00:00:00Z")
        self.assertEqual(set(tasks), set("ABCDEFGH"))
        for task in tasks.values():
            self.assertNotIn("264", task["text"])
            self.assertNotIn(".ai/", task["text"])
        with self.assertRaises(policy.Blocked):
            route.tasks("blind", "GOOGL", "2026-12-14T00:00:00Z", "2026-12-15T00:00:00Z")
        p = policy.assign(tasks, .5, {})
        for k in "ABFGH":
            self.assertIn(p[k], ["astra","fable"])
        for k in "CDE":
            self.assertIn(p[k], ["sol","opus"])
        self.assertEqual(p["G"], "fable")
        self.assertEqual(p, dict(A="astra", B="fable", C="opus", D="sol", E="opus",
                                 F="fable", G="fable", H="astra"))
        self.assertNotEqual(policy.assign(tasks,.25,{}),policy.assign(tasks,.75,{}))
