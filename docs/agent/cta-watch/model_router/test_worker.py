"""Offline only. All CLI calls, responses, account checks and pipe I/O are synthetic."""

import io
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

if __package__:
    from . import worker
else:
    import worker


ASTRA = "gpt-6.3-astra"
FABLE = "claude-fable-5-2"
AUTH = dict(loggedIn=True, authMethod="claude.ai", apiProvider="firstParty", subscriptionType="max")
CLAUDE_END = {
    "type": "result", "subtype": "success", "result": "查核結果", "is_error": False,
    "modelUsage": {FABLE: {"outputTokens": 8}},
    "usage": {"input_tokens": 11, "cache_read_input_tokens": 4, "cache_creation_input_tokens": 3,
              "output_tokens": 8},
}
CODEX_END = [
    {"type": "item.completed", "item": {"type": "agent_message", "text": "查核結果"}},
    {"type": "turn.completed", "usage": {"input_tokens": 17, "cached_input_tokens": 3,
                                         "output_tokens": 6, "reasoning_output_tokens": 2}},
]


def fake_process(events=(), errors=b"", *, code=0, timeout=False):
    class Fake:
        pid = 100
        returncode = None if timeout else code
        stdout = io.BytesIO(b"".join(json.dumps(e).encode() + b"\n" for e in events))
        stderr = io.BytesIO(errors)
        stdin = io.BytesIO()

        def wait(self, timeout):
            assert timeout == 7200
            if self.returncode is None:
                raise subprocess.TimeoutExpired("fake", timeout)
            return self.returncode

        def communicate(self, timeout):
            assert timeout == 15
            return self.stdout.getvalue(), None

    return Fake()


class WorkerTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.directory.joinpath("start.json").write_bytes(b"{}")
        self.popen = self.enterContext(patch.object(worker.subprocess, "Popen"))
        self.enterContext(patch.object(worker, "resolve_codex", return_value=Path("codex.exe")))
        self.enterContext(patch.object(worker.shutil, "which", return_value="claude.exe"))
        self.enterContext(patch.dict(os.environ, {"ANTHROPIC_API_KEY": "fake", "OPENAI_API_KEY": "fake"}))

    def dispatch(self, proc, *, claude=False, auth=AUTH, web=False, prompt="公開資料"):
        self.popen.side_effect = [fake_process([auth]), proc] if claude else [proc]
        result = worker.run_worker(
            provider="claude" if claude else "codex", model=FABLE if claude else ASTRA,
            effort="max" if claude else "ultra", directory=self.directory, prompt=prompt, web=web,
        )
        self.assertEqual((self.directory / "start.json").read_bytes(), b"{}")
        self.assertFalse((self.directory / "seal.json").exists())
        self.assertNotIn("fake", json.dumps(result))
        return result

    def test_codex_usage_and_lock(self):
        result = self.dispatch(fake_process(CODEX_END))
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["model_evidence"], "cli_argument_only")
        self.assertIsNone(result["observed_model"])
        self.assertEqual(result["usage"]["input_tokens"], 17)
        self.assertEqual(result["usage"]["reasoning_output_tokens"], 2)
        self.assertIsNone(result["usage"]["cache_write_tokens"])
        cmd = self.popen.call_args.args[0]
        for flag in ["--ephemeral", "--json", "read-only", "--ignore-user-config", "web_search=disabled",
                     "agents.enabled=false", ASTRA, "model_reasoning_effort=ultra"]:
            self.assertIn(flag, cmd)
        self.assertNotIn("OPENAI_API_KEY", self.popen.call_args.kwargs["env"])
        self.assertNotEqual(self.popen.call_args.kwargs["cwd"], str(self.directory))
        self.assertIn("[peer: no delegation]", (self.directory / "scope.txt").read_text("utf8"))
        self.assertEqual(self.dispatch(fake_process())["error"], "directory_in_use")
        self.assertEqual(self.popen.call_count, 1)
        self.assertEqual((self.directory / "record.md").read_text("utf8"), "查核結果")

    def test_claude_evidence_and_normalization(self):
        events = [
            {"type": "system", "subtype": "init", "model": FABLE, "tools": ["WebSearch", "WebFetch"]},
            {"type": "assistant", "message": {"model": FABLE, "content": [
                {"type": "tool_use", "name": "WebSearch", "input": {"query": "GOOG filing"}}]}},
            {"type": "rate_limit_event", "rate_limit_info": {
                "status": "allowed", "utilization": .12, "rateLimitType": "five_hour"}},
            CLAUDE_END,
        ]
        result = self.dispatch(fake_process(events), claude=True, web=True)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["observed_model"], FABLE)
        self.assertIn("modelUsage", result["model_evidence"])
        self.assertEqual(result["query_count"], 1)
        self.assertIn("GOOG filing", (self.directory / "queries.json").read_text("utf8"))
        self.assertEqual(result["usage"]["input_tokens"], 18)
        self.assertEqual(result["usage"]["cache_write_tokens"], 3)
        self.assertEqual(result["live_limits"]["windows"][0]["used_pct"], 12)
        for call in self.popen.call_args_list:
            self.assertNotIn("ANTHROPIC_API_KEY", call.kwargs["env"])
        cmd = self.popen.call_args.args[0]
        for flag in ["--restricted", "--safe-mode", "--strict-mcp-config", "--no-session-persistence",
                     "dontAsk", "--tools", "WebSearch,WebFetch", FABLE, "max"]:
            self.assertIn(flag, cmd)

    def test_no_billed_key(self):
        result = self.dispatch(fake_process(), claude=True, auth=dict(AUTH, authMethod="api_key"))
        self.assertEqual(result["error"], "subscription_unverified")
        self.assertEqual(self.popen.call_count, 1)
        self.assertNotIn("-p", self.popen.call_args.args[0])

    def test_official_team_oauth(self):
        result = self.dispatch(fake_process([CLAUDE_END]), claude=True,
                               auth=dict(AUTH, subscriptionType="team"))
        self.assertEqual(result["status"], "ok")
        self.assertEqual(self.popen.call_count, 2)

    def test_unsupported_effort(self):
        result = worker.run_worker(provider="claude", model=FABLE, effort="ultra",
                                   directory=self.directory, prompt="公開資料", web=True)
        self.assertEqual(result["error"], "effort_unverified")
        self.popen.assert_not_called()

    def test_claude_no_tools_unknown_caches(self):
        result = self.dispatch(fake_process([dict(
            CLAUDE_END, usage={"input_tokens": 9, "output_tokens": 2},
        )]), claude=True)
        args = self.popen.call_args.args[0]
        self.assertEqual(args[args.index("--tools") + 1], "")
        self.assertNotIn("--allowedTools", args)
        self.assertFalse(result["usage_complete"])
        self.assertIsNone(result["usage"]["input_tokens"])
        self.assertEqual(result["usage"]["uncached_input_tokens"], 9)

    def test_codex_query_allowlist(self):
        event = {"type": "item.completed", "item": {"type": "web_search", "action": {
            "type": "search", "queries": ["GOOG filings"], "extra": "fake",
        }}}
        result = self.dispatch(fake_process([event, *CODEX_END]), web=True)
        self.assertEqual(result["query_count"], 1)
        self.assertIn("web_search=live", self.popen.call_args.args[0])
        self.assertNotIn("fake", (self.directory / "queries.json").read_text("utf8"))

    def test_claude_raw_limit_error(self):
        event = dict(CLAUDE_END, is_error=True, result="You've hit your session limit. fake")
        result = self.dispatch(fake_process([event], code=1), claude=True)
        self.assertEqual(result["status"], "limited")
        self.assertFalse((self.directory / "record.md").exists())

    def test_overage_stops(self):
        event = {"type": "rate_limit_event", "rate_limit_info": {"isUsingOverage": True}}
        result = self.dispatch(fake_process([event, CLAUDE_END]), claude=True)
        self.assertEqual(result["status"], "limited")
        self.assertTrue(result["live_limits"]["overage_enabled"])
        self.assertFalse((self.directory / "record.md").exists())

    def test_session_limit_and_no_stderr_persistence(self):
        event = {"type": "rate_limit_event", "rate_limit_info": {"status": "rejected"}}
        result = self.dispatch(fake_process([event], b"fake private error", code=1), claude=True)
        self.assertEqual(result["status"], "limited")
        self.assertEqual(result["live_limits"]["status"], "limited")
        self.assertFalse((self.directory / "record.md").exists())
        self.assertEqual(self.popen.call_count, 2)

    def test_model_mismatch(self):
        event = dict(CLAUDE_END, modelUsage={"claude-opus-5-5": {}})
        result = self.dispatch(fake_process([event]), claude=True)
        self.assertEqual(result["status"], "mismatch")
        self.assertFalse((self.directory / "record.md").exists())

    def test_private_scope(self):
        result = self.dispatch(fake_process(), prompt="password=fake")
        self.assertEqual(result["status"], "failed")
        self.popen.assert_not_called()

    def test_unexpected_tool(self):
        event = {"type": "item.completed", "item": {"type": "command_execution"}}
        result = self.dispatch(fake_process([event, *CODEX_END]))
        self.assertEqual(result["error"], "unexpected_tool")

    def test_timeout_without_kill_or_retry(self):
        result = self.dispatch(fake_process(timeout=True))
        self.assertEqual(result["status"], "timeout")
        self.assertEqual(result["pid"], 100)
        self.assertEqual(self.popen.call_count, 1)


if __name__ == "__main__":
    unittest.main()
