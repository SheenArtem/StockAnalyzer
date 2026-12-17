"""Synthetic recovery checks. No private data or live CLI calls."""
from pathlib import Path
import importlib.util
import tempfile
import unittest
from unittest.mock import patch

import slots

src = Path(__file__).resolve().parents[1] / "bootstrap.py"
spec = importlib.util.spec_from_file_location("cta_bootstrap", src)
bootstrap = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bootstrap)


class Restore(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for name in ("AGENTS.md", "docs/agent/cta-research.md"):
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
        self.dest = self.root / bootstrap.WATCH
        self.jobs = dict(jobs={key: dict(id="test-" + key, rrule=cron, timezone="America/New_York",
                                        original_sha256="a" * 64, active_sha256="b" * 64,
                                        other_fields_unchanged=True)
                               for key, cron in slots.TRIGGERS.items()})

    def test_preview_create_and_no_overwrite(self):
        self.assertEqual(bootstrap.prepare(self.root), 17)
        self.assertFalse(self.dest.parent.exists())
        bootstrap.prepare(self.root, True)
        for p, name in bootstrap.files():
            self.assertEqual(p.read_bytes(), (self.dest / name).read_bytes())
        self.assertFalse(list(self.dest.rglob("*.json")))
        f = self.dest / "latest.md"
        f.write_text("preserve")
        with self.assertRaises(FileExistsError):
            bootstrap.prepare(self.root, True)
        self.assertEqual(f.read_text(), "preserve")

    def test_unrestored_or_empty(self):
        with self.assertRaises(slots.Blocked):
            slots.restore()
        bootstrap.prepare(self.root, True)
        with patch.object(slots, "HERE", self.dest / "model_router"), patch.dict(slots.SLOTS):
            slots.write(slots.HERE / "activation.json", self.jobs)
            with self.assertRaises(slots.Blocked):
                slots.restore()
            for name in ("calendar.csv", "tw2374.csv", "latest.md"):
                (self.dest / name).write_text("header\nfixture\n")
            slots.restore()
            self.assertEqual(slots.SLOTS["ET0945"][0], "test-ET0945")

    def test_reject_missing_or_changed_bindings(self):
        path = self.root / "activation.json"
        with self.assertRaises(slots.Blocked):
            slots.restored_slots(path)
        row = self.jobs["jobs"]["ET1845"]
        for field, value in [("id", "test-ET0945"), ("rrule", "bad"), ("timezone", "UTC"),
                             ("original_sha256", "bad"), ("other_fields_unchanged", False)]:
            with self.subTest(field=field), patch.dict(row, {field: value}):
                slots.write(path, self.jobs)
                with self.assertRaises(slots.Blocked):
                    slots.restored_slots(path)

    def test_no_prompt_edit(self):
        with patch.dict(slots.SLOTS, {"ET0945": ("test", "", "")}), patch.object(slots.shutil, "which") as find:
            with self.assertRaises(slots.Blocked):
                slots.orca("automations", "edit", "test", "--prompt=different")
            find.assert_not_called()
