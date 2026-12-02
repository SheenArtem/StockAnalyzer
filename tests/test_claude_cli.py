"""claude_cli 的回歸測試（2026-11-11）。

釘住的 bug：Claude Code 原生安裝位置 `~/.local/bin` 不在排程啟動行程的 PATH 內，
`shutil.which("claude")` 回 None；舊碼在 import 時退回裸字串 "claude" 並快取，之後每次
呼叫都是 `[WinError 2]` —— 網頁端 AI 報告 / 總經 AI 分析從 2026-09-18 掛到 11-11，
而排程端（BAT 自己補 PATH）一切正常，所以沒人發現。

全部是純單元測試：不連網、不呼叫真的 Claude CLI。
"""
import os
import subprocess
from pathlib import Path

import pytest

import claude_cli

_EXE = "claude.exe" if os.name == "nt" else "claude"
_TOOLS = Path(__file__).resolve().parent.parent / "tools"


@pytest.fixture
def no_claude_on_path(monkeypatch, tmp_path):
    """模擬排程啟動的行程：PATH 找不到 claude，家目錄指到乾淨的 tmp_path。"""
    monkeypatch.setattr(claude_cli.shutil, "which", lambda name: None)
    monkeypatch.setattr(claude_cli.Path, "home", classmethod(lambda cls: tmp_path))
    return tmp_path


def _install_native(home):
    exe = home / ".local" / "bin" / _EXE
    exe.parent.mkdir(parents=True)
    exe.write_bytes(b"")
    return exe


def _ok(stdout="X"):
    return subprocess.CompletedProcess([], 0, stdout=stdout, stderr="")


# ------------------------------------------------------------ find_claude_cli

def test_path_lookup_wins(monkeypatch):
    monkeypatch.setattr(claude_cli.shutil, "which", lambda name: r"C:\somewhere\claude.cmd")
    assert claude_cli.find_claude_cli() == r"C:\somewhere\claude.cmd"


def test_falls_back_to_native_install_when_not_on_path(no_claude_on_path):
    """釘住 bug 本身：舊碼在這個情境回裸字串 "claude"，執行時才 [WinError 2]。"""
    exe = _install_native(no_claude_on_path)
    assert claude_cli.find_claude_cli() == str(exe)


def test_missing_cli_raises_and_names_the_searched_location(no_claude_on_path):
    with pytest.raises(FileNotFoundError) as exc:
        claude_cli.find_claude_cli()
    assert str(no_claude_on_path / ".local" / "bin" / _EXE) in str(exc.value)


def test_resolved_on_every_call_not_cached_at_import(no_claude_on_path):
    """Streamlit 行程常駐數天：CLI 事後才裝好 / 搬家，不重啟也要找得到。"""
    with pytest.raises(FileNotFoundError):
        claude_cli.find_claude_cli()
    exe = _install_native(no_claude_on_path)
    assert claude_cli.find_claude_cli() == str(exe)


# ----------------------------------------------------------------- run_claude

def test_run_claude_builds_the_print_mode_command(monkeypatch):
    seen = {}

    def fake_run(cmd, **kw):
        seen["cmd"], seen["kw"] = cmd, kw
        return _ok()

    monkeypatch.setattr(claude_cli, "find_claude_cli", lambda: "CLI")
    monkeypatch.setattr(claude_cli.subprocess, "run", fake_run)
    claude_cli.run_claude("PROMPT", model="opus", effort="max", allowed_tools="*", timeout=7)

    assert seen["cmd"] == ["CLI", "-p", "--model", "opus", "--effort", "max",
                           "--allowedTools", "*", "--output-format", "text"]
    assert seen["kw"]["input"] == "PROMPT"
    assert seen["kw"]["timeout"] == 7
    assert seen["kw"]["encoding"] == "utf-8"


# ------------------------------------------- 網頁端主呼叫 = 最新 Opus + max

def test_web_profile_is_the_opus_alias_not_a_pinned_version():
    """alias 才會自動跟上新版 Opus；寫死 `claude-opus-x-y` 就不會（使用者 2026-11-11 指定）。"""
    assert claude_cli.WEB_MODEL == "opus"
    assert claude_cli.WEB_EFFORT == "max"


def test_ai_report_main_calls_use_the_web_profile(monkeypatch):
    import ai_report
    seen = []
    monkeypatch.setattr(ai_report, "run_claude", lambda prompt, **kw: seen.append(kw) or _ok())
    monkeypatch.setattr(ai_report, "assemble_prompt", lambda *a, **k: "p")
    monkeypatch.setattr(ai_report, "assemble_dashboard_prompt", lambda *a, **k: "p")

    ai_report.generate_report("T", None, None, None, None, None)
    ai_report.generate_report_html("T", None, None, None, None, None)

    assert len(seen) == 2
    for kw in seen:
        assert (kw["model"], kw["effort"], kw["allowed_tools"]) == ("opus", "max", "*")


def test_macro_researcher_a_uses_the_web_profile(monkeypatch):
    monkeypatch.syspath_prepend(str(_TOOLS))
    import macro_compass_report
    seen = []
    monkeypatch.setattr(macro_compass_report, "run_claude",
                        lambda prompt, **kw: seen.append(kw) or _ok("OUT"))

    assert macro_compass_report.call_claude_opus("p") == (True, "OUT")
    assert (seen[0]["model"], seen[0]["effort"]) == ("opus", "max")
    # 不能是 "*"：Opus 會把「輸出 HTML」當 agentic 任務自己寫檔（2026-06-22 事故）
    assert seen[0]["allowed_tools"] == "WebSearch,WebFetch"


# ----------------------------------------------------- 找不到 CLI 要講清楚

def test_ai_report_names_the_missing_cli(no_claude_on_path, monkeypatch):
    import ai_report
    monkeypatch.setattr(ai_report, "assemble_dashboard_prompt", lambda *a, **k: "p")

    ok, msg, data = ai_report.generate_report_html("T", None, None, None, None, None)

    assert ok is False and data is None
    assert "找不到 Claude CLI" in msg


def test_web_research_skips_cleanly_when_cli_missing(no_claude_on_path):
    import report_web_research

    out = report_web_research.run_web_research("2330", "台積電")

    assert out == {'ok': False, 'brief': None, 'n_angles': 0, 'elapsed_s': 0.0}
