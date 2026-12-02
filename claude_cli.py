"""Claude CLI 呼叫的單一入口（網頁端個股 AI 報告 / 研究子代理 / 總經風向報告共用）。

為什麼需要：Claude Code 原生安裝器把執行檔放在 `~/.local/bin`，但這個目錄只會被互動式
shell 的 profile 加進 PATH。由工作排程器啟動的 Streamlit 行程 PATH 裡沒有它，
`shutil.which("claude")` 回 None，舊碼退回裸字串 "claude" 後 `[WinError 2]` ——
網頁端 AI 報告與總經 AI 分析自 2026-09-18（npm 版改原生版）起全數失敗，2026-11-11 修復。

本模組只負責兩件事：
1. `find_claude_cli()`：PATH 找不到時改查原生安裝位置。每次呼叫都重新解析、不在 import 時
   快取 —— Streamlit 行程常駐數天，CLI 重裝或搬家後不必重啟 App。
2. `WEB_MODEL` / `WEB_EFFORT`：網頁端主呼叫的模型與 effort 唯一定義處
   （規範見 docs/agent/llm-usage.md）。
"""
from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

# 網頁端主呼叫（個股 AI 報告、總經風向報告）的模型與 effort。
# "opus" 是 Claude Code 的模型別名 (alias)，由 CLI 解析成當下最新的 Opus（Opus 4.7 起原生
# 1M context，不需 [1m] 後綴）。刻意不寫死版本號：新版 Opus 上線後不用改 code。
WEB_MODEL = "opus"
WEB_EFFORT = "max"


def find_claude_cli() -> str:
    """回傳 Claude CLI 的絕對路徑；找不到時 raise FileNotFoundError（訊息含找過的位置）。"""
    found = shutil.which("claude")
    if found:
        return found
    native = Path.home() / ".local" / "bin" / ("claude.exe" if os.name == "nt" else "claude")
    if native.is_file():
        return str(native)
    raise FileNotFoundError(
        f"PATH 內沒有 claude，原生安裝位置 {native} 也不存在；請確認已安裝 Claude Code"
    )


def run_claude(prompt: str, *, model: str, effort: str, allowed_tools: str,
               timeout: int) -> subprocess.CompletedProcess:
    """以 `claude -p`（非互動）跑一次 prompt，prompt 走 stdin，回傳 CompletedProcess。

    不吞例外：FileNotFoundError（找不到 CLI）與 subprocess.TimeoutExpired 交給呼叫端
    依各自的回傳慣例處理。`--effort` 必須顯式帶，`claude -p` 不繼承 settings.json 的
    effortLevel。
    """
    cmd = [find_claude_cli(), "-p",
           "--model", model,
           "--effort", effort,
           "--allowedTools", allowed_tools,
           "--output-format", "text"]
    return subprocess.run(cmd, input=prompt, capture_output=True, text=True,
                          timeout=timeout, encoding="utf-8")
