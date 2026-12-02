# LLM Usage Rules (mandatory)

任何呼叫 Claude CLI / LLM SDK 的程式碼必讀（route 自 `AGENTS.md`）。

| Module | LLM | model flag | effort | extra flag | timeout |
|---|---|---|---|---|---|
| **AI Report** (`ai_report.py` / `ai_report_pipeline.py` / `strong_stocks_ai_analysis.py`) | Claude | `--model opus`（alias＝最新 Opus，原生 1M context） | `--effort max` | `--allowedTools "*"` | 7200s (2h) |
| **News / short-form / metadata extract** | Claude | `--model sonnet` | `--effort xhigh` | (optional) `--allowedTools` | 600s |
| **Calendar / structured table extract** | Claude | `--model haiku` | — (fast+cheap, no thinking) | — | 600s |
| **Sector tag extract (YT VTT / batch)** | Claude | `--model sonnet` | `--effort xhigh` | — | 600s |
| **Brokerage YT extract** (`tools/extract_yt_brokerage.py`) | codex GPT-5.5 (primary) + Claude Sonnet (fallback) | codex `-c model_reasoning_effort=medium` / claude `--model sonnet` | claude `--effort xhigh` | — | 600s |
| **Multi-agent debate / exploratory** + **AI Report 研究階段** (`report_web_research.py`) | Claude | `--model sonnet` | `--effort xhigh` | `--allowedTools "WebSearch,WebFetch"` | 600s |
| **Macro Compass** (`tools/macro_compass_report.py`) | Claude | 研究員 A `--model opus`（alias＝最新 Opus）；研究員 B（第二視角）+ council `--model sonnet` | A `--effort max`；B + council `--effort xhigh` | `--allowedTools "WebSearch,WebFetch"` | A 7200s (2h) / B 900s / council 600s |
| **Theme curation** (`tools/curate_themes_pipeline.py`) | Claude | `--model sonnet` | `--effort xhigh` | `--allowedTools "WebSearch,WebFetch" --output-format json` | 420s/單題材 |

**⚠️ `--effort` 強制**：`claude -p` **不繼承** `~/.claude/settings.json` 的 `effortLevel`（即使設 max 也 0 reasoning tokens）— 必須 CLI 顯式帶 `--effort`。Haiku 例外（不開 thinking）。

**⚠️ 網頁端主呼叫＝最新 Opus + effort max（2026-11-11 使用者指定）**：個股 AI 報告與總經風向報告（研究員 A）的模型 / effort 只定義在 `claude_cli.py` 的 `WEB_MODEL = "opus"` / `WEB_EFFORT = "max"`。`opus` 是 CLI alias，由 Claude Code 解析成當下最新的 Opus —— **不要改回寫死版本號**（如 `claude-opus-4-8[1m]`），否則新版上線後不會自動跟上。

**⚠️ Claude CLI 路徑**：網頁端一律經 `claude_cli.run_claude()` / `find_claude_cli()`，不要再寫 `shutil.which("claude") or "claude"`。原生安裝的 `~/.local/bin` 不在排程啟動行程的 PATH 內，裸字串 fallback 只會得到 `[WinError 2]`（2026-09-18～11-11 網頁端 AI 報告全數失敗的根因）。`tools/` 下的排程腳本仍各自用 `shutil.which`，靠 `run_scanner.bat` 把該目錄補進 PATH；其他手動 BAT 沒有補。

**How to apply**:

- New call → pick from table；model + effort + timeout 必須照表
- Grep before changing — `claude.*-p` / `--model` / `--effort` / `run_claude(`
- AI Report 必須最新 Opus（`opus` alias）+ effort max + `--allowedTools "*"`
- No `timeout=None` — 一律明確秒數
- 新增 codex / OpenAI / 其他 provider → 先在此表加列 + 註明 fallback 順序

> 設計緣由（Opus/Sonnet/Haiku 分工、Gemini 撤除史、codex A/B 結果）見 Claude memory `feedback_llm_usage_rules`。
