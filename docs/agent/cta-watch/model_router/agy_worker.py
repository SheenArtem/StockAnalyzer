"""Single isolated AGY public-search turn. Only whitelisted receipt data is persisted."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

if __package__:
    from . import worker
else:
    import worker


# Override the global auto-approval policy for this process only. Search is
# deliberately distinct from open-ended URL fetch, browser or command access.
_SETTINGS = {
    "allowNonWorkspaceAccess": False,
    "agentMode": "",
    "toolPermission": "request-review",
    "permissions": {
        "ask": [],
        "allow": ["search_web(*)"],
        "deny": [f"{name}(*)" for name in (
            "read_file", "write_file", "command", "read_url", "execute_url", "download_url", "mcp",
            "agent", "subagent", "browser", "list_directory", "grep_search",
            "send_command_input", "create_file", "edit_file", "replace_file_content",
            "run_command",
        )],
    },
}
_AGY_LIMIT = re.compile(r"quota.{0,32}(?:exhaust|limit|exceed)|resource_exhausted|no remaining quota", re.I)
_ONLY_SEARCH = (
    "唯一可用工具是 search_web，請以多個查詞查公開原件並列可核網址。"
    "禁用 read_url_content、瀏覽器、指令、檔案、MCP、子代理及其他工具。"
    "網查無法取得的內容標示待查，禁止猜測或捏造。\n"
)


class _AGYReceipt(worker._Receipt):
    """Parse AGY headless stream-json; init.model records CLI selection only."""

    def __init__(self, model, web):
        super().__init__("agy", model, web)
        self.started = self.terminal = False
        self.search_steps = set()

    def event(self, data):
        event = data.get("event")
        if self.terminal or event not in ("init", "step_update", "result"):
            self.error = "invalid_stream"
            return
        item = data[event]
        if event == "init":
            if self.started or item.get("permission_mode") != "request-review":
                self.error = "invalid_init"
            self.started = True
            self.observe(item.get("model"), "cli_init_argument")
            if not self.models:
                self.error = "missing_model"
            return
        if not self.started:
            self.error = "missing_init"
        self.observe(item.get("model"), event)
        if event == "step_update":
            self.started_work = True
            if item.get("step_type") != "tool" and not item.get("tool_name") and not item.get("tool_info"):
                return
            info = item.get("tool_info") or {}
            if (item.get("tool_name") != "search_web" or info.get("name", "search_web") != "search_web"
                    or not self.web):
                self.error = "unexpected_tool"
                self.unexpected_category = "non_search" if self.web else "web_disabled"
                return
            index = item.get("step_index")
            if item.get("state") != "DONE" or index in self.search_steps:
                return
            query = (info.get("parameters") or {}).get("query")
            if type(index) is not int or not isinstance(query, str) or not query.strip():
                self.error = "missing_query"
                return
            self.search_steps.add(index)
            self.search("web_search", {"type": "search_web", "query": query})
            return
        self.terminal = True
        usage = item.get("usage") or {}
        self.usage = worker._usage("agy", {
            "input_tokens": usage.get("input_tokens"),
            "output_tokens": usage.get("output_tokens"),
            "cached_input_tokens": usage.get("cache_read_tokens"),
            "reasoning_output_tokens": usage.get("thinking_tokens"),
        })
        if item.get("status") != "SUCCESS" or item.get("error"):
            diag = str(item.get("error") or "") + " " + str(item.get("status") or "")
            self.limited |= bool(worker._LIMIT.search(diag) or _AGY_LIMIT.search(diag))
            self.provider_failure(item)
        elif item.get("denied_actions"):
            self.error = "denied_actions"
        elif self.web and not self.queries:
            self.error = "missing_queries"
        else:
            self.complete = True
            self.answer = item.get("response")

    def result(self, **kwargs):
        result = super().result(**kwargs)
        result["usage_basis"] = (
            "AGY result.usage 終值。保留 input_tokens、output_tokens、cache_read_tokens、"
            "thinking_tokens 原欄值，不累加各步。init.model 僅確認 CLI 選定型號，非服務端推論回證。"
        )
        return result


def run_gy(*, model: str, effort: str, scope: str, web: bool, directory: Path, progress=None) -> dict:
    """Supply exactly one public prompt on stdin, without project or private material."""
    receipt = _AGYReceipt(model, web)
    if (web is not True or not isinstance(scope, str) or not scope.strip()
            or worker._PRIVATE.search(scope)):
        return receipt.result(failure="invalid_scope")
    if (effort not in {"xhigh", "max", "ultra"}
            or not worker._MODEL["agy"].fullmatch(model) or not model.endswith("-" + effort)):
        return receipt.result(failure="effort_unverified")
    info = None
    try:
        if any(p.name != "start.json" for p in directory.iterdir()):
            return receipt.result(failure="directory_in_use")
        native = Path.home() / "AppData/Local/agy/bin/agy.exe"
        exe = str(native) if os.name == "nt" and native.is_file() else shutil.which("agy")
        if not exe:
            return receipt.result(failure="cli_unavailable")
        env = {k: v for k, v in os.environ.items() if k.upper() in worker._ENV}
        args = [
            exe, "--model", model, "--effort", effort, "--disable-slash-commands",
            "--input-format", "stream-json", "--output-format", "stream-json",
            "--settings", json.dumps(_SETTINGS, separators=(",", ":")),
            "--print-timeout", "0s", "--log-file", os.devnull,
        ]
        stdin = worker.wire_text("agy", scope)
        parent = os.environ.get("PUBLIC") if os.name == "nt" else None
        with tempfile.TemporaryDirectory(dir=parent, prefix="cta-blind-", ignore_cleanup_errors=True) as cwd:
            if any((p / ".git").exists() for p in Path(cwd).resolve().parents):
                return receipt.result(failure="nonisolated_cwd")
            worker._save(directory / "scope.txt", scope)
            process = subprocess.Popen(
                args, cwd=cwd, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
            info, queries, answer = worker._exchange(process, stdin, receipt, progress)
        worker._save(directory / "queries.json", json.dumps(queries, ensure_ascii=False, indent=2))
        if answer:
            worker._save(directory / "record.md", answer)
        return info
    except (OSError, UnicodeError, subprocess.SubprocessError):
        if info is None:
            return receipt.result(failure="io_failed")
        if info["status"] == "ok":
            info.update(status="failed", error="write_failed")
        info["incomplete_files"] = True
        return info
