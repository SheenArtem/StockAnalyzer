"""Offline launcher tests. No provider, scheduler, or live CTA job data."""
import copy
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import slots


BASE = {"model": "gpt-6.3-astra", "effort": "ultra"}
NEWER = dict(BASE, model="gpt-6.10-astra")
ARGS = "--model gpt-6.3-astra -c model_reasoning_effort=ultra"


class LauncherTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        self.tasks = {}
        allowed = {}
        for name, cron in (("ET0945", "45 9 * * 1-5"), ("ET1845", "45 18 * * *")):
            ident = "synthetic-" + name
            prompt = f"測試 {name}。{slots.OLD}禁止{slots.BAN} 提交。"
            allowed[name] = (ident, cron, slots.sha(prompt))
            self.tasks[name] = dict(
                id=ident, prompt=prompt, timezone="America/New_York", rrule=cron,
                agentId="codex", enabled=True, workspaceMode="existing",
                reuseSession=False, precheck=None, nextRunAt="2026-12-20",
                extraAgentArgs=ARGS, launchSetup={"extraAgentArgs": ARGS},
                updatedAt=1, workspaceId="synthetic", other={"preserve": True},
            )
        self.tasks["unrelated"] = {"id": "ignore", "prompt": "不應更動"}
        self.before = copy.deepcopy(self.tasks)
        self.edits = []
        for patch in (
            mock.patch.object(slots, "HERE", self.folder),
            mock.patch.object(slots, "SLOTS", allowed),
            mock.patch.object(slots, "orca", side_effect=self.fake_orca),
            mock.patch.object(slots.subprocess, "run", side_effect=AssertionError("offline only")),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    def fake_orca(self, command, action, *args):
        self.assertEqual(command, "automations")
        if action == "list":
            return {"automations": copy.deepcopy(list(self.tasks.values()))}
        self.assertEqual(action, "edit")
        ident, *flags = args
        self.edits.append(args)
        task = next(t for t in self.tasks.values() if t["id"] == ident)
        self.assertNotEqual(ident, "ignore")
        if flags[0] == "--prompt":
            self.assertEqual(len(flags), 2)
            task["prompt"] = flags[1]
        else:
            self.assertEqual(len(flags), 1)
            self.assertTrue(flags[0].startswith("--extra-agent-args="))
            value = flags[0].split("=", 1)[1]
            task["extraAgentArgs"] = task["launchSetup"]["extraAgentArgs"] = value
        task["updatedAt"] += 1
        return {}

    def test_activation_only_replaces_authorized_clauses_once(self):
        audit = slots.sync(BASE, install=True)
        self.assertEqual(len(self.edits), 2)
        self.assertEqual(slots.read(self.folder / "activation.json")["jobs"], audit)
        expected = copy.deepcopy(self.before)
        for key in slots.SLOTS:
            job = expected[key]
            job["prompt"] = job["prompt"].replace(slots.OLD, slots.NEW.format(slot=key))
            job["prompt"] = job["prompt"].replace(slots.BAN, slots.SCOPED)
            job["updatedAt"] += 1
            self.assertTrue(audit[key]["edited"])
            self.assertEqual(audit[key]["active_args"], ARGS)
        self.assertEqual(self.tasks, expected)
        again = slots.sync(BASE, install=True)
        self.assertFalse(any(v["edited"] for v in again.values()))
        self.assertEqual(len(self.edits), 2)
        self.assertEqual(slots.read(self.folder / "activation.json")["jobs"], audit)

    def test_upgrade_keeps_prompt_timing_and_unrelated_job(self):
        with self.assertRaises(slots.Blocked):
            slots.sync(NEWER)
        self.assertFalse(self.edits)
        slots.sync(BASE, install=True)
        expected = copy.deepcopy(self.tasks)
        self.edits.clear()
        args = "--model gpt-6.10-astra -c model_reasoning_effort=ultra"
        for key in slots.SLOTS:
            task = expected[key]
            task["extraAgentArgs"] = task["launchSetup"]["extraAgentArgs"] = args
            task["updatedAt"] += 1
        audit = slots.sync(NEWER)
        self.assertEqual(slots.read(self.folder / "upgrade-gpt-6.10-astra.json")["jobs"], audit)
        slots.sync(NEWER)
        self.assertEqual(self.tasks, expected)
        self.assertEqual(self.edits, [(v[0], "--extra-agent-args=" + args) for v in slots.SLOTS.values()])
        for bad in (BASE, dict(NEWER, effort="max"), dict(NEWER, model="gpt-8-sol"),
                    dict(NEWER, model="gpt-7-astra --unexpected")):
            with self.subTest(bad=bad), self.assertRaises(slots.Blocked):
                slots.sync(bad)
        self.assertEqual(len(self.edits), 2)

    def test_invalid_second_slot_prevents_any_first_write(self):
        extra = ARGS + " --keep-me"
        for change in (dict(enabled=False), dict(precheck="other"), dict(reuseSession=True),
                       dict(timezone="UTC"), dict(rrule="* * * * *"), dict(id="different"),
                       dict(launchSetup={}), dict(prompt="modified " + self.before["ET1845"]["prompt"]),
                       dict(extraAgentArgs=extra, launchSetup={"extraAgentArgs": extra})):
            with self.subTest(change=change):
                self.tasks = copy.deepcopy(self.before)
                self.tasks["ET1845"].update(change)
                with self.assertRaises(slots.Blocked):
                    slots.sync(BASE, install=True)
                self.assertEqual(self.edits, [])

    def test_concurrent_modification_before_after_and_final_readback(self):
        original = slots.jobs
        for change_at, writes in ((2, 0), (3, 1), (6, 2)):
            with self.subTest(change_at=change_at):
                self.tasks = copy.deepcopy(self.before)
                self.edits.clear()

                def concurrent_jobs():
                    if reader.call_count == change_at:
                        self.tasks["ET0945"]["other"]["preserve"] = "external change"
                    return original()

                with mock.patch.object(slots, "jobs", side_effect=concurrent_jobs) as reader:
                    with self.assertRaises(slots.Blocked):
                        slots.sync(BASE, install=True)
                self.assertEqual(len(self.edits), writes)
                self.assertEqual(self.tasks["ET0945"]["other"]["preserve"], "external change")
                self.assertFalse((self.folder / "activation.json").exists())


if __name__ == "__main__":
    unittest.main()
