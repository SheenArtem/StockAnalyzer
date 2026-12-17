# LLM Usage Rules (mandatory)

任何呼叫 Claude CLI / LLM SDK 的程式碼必讀（route 自 `AGENTS.md`）。

| Module | LLM | model flag | effort | extra flag | timeout |
|---|---|---|---|---|---|
| **CTA 研究與追蹤**（含更新、重算、稽核） | Codex 與 Claude 可並行 | Codex `--model <當期旗艦 ID>`，Claude Code `--model fable`（先核對解析版本） | Astra `-c model_reasoning_effort=ultra`，Fable `--effort max` | 各用獨立上下文，權限依任務 | 直接呼叫 CLI 時各 7200s，ORCA 原生工作依主機設定 |
| **AI Report** (`ai_report.py` / `ai_report_pipeline.py` / `strong_stocks_ai_analysis.py`) | Claude | `--model claude-opus-4-8[1m]` | `--effort max` | `--allowedTools "*"` | 7200s (2h) |
| **News / short-form / metadata extract** | Claude | `--model sonnet` | `--effort xhigh` | (optional) `--allowedTools` | 600s |
| **Calendar / structured table extract** | Claude | `--model haiku` | — (fast+cheap, no thinking) | — | 600s |
| **Sector tag extract (YT VTT / batch)** | Claude | `--model sonnet` | `--effort xhigh` | — | 600s |
| **Brokerage YT extract** (`tools/extract_yt_brokerage.py`) | codex GPT-5.5 (primary) + Claude Sonnet (fallback) | codex `-c model_reasoning_effort=medium` / claude `--model sonnet` | claude `--effort xhigh` | — | 600s |
| **Multi-agent debate / exploratory** + **AI Report 研究階段** (`report_web_research.py`) | Claude | `--model sonnet` | `--effort xhigh` | `--allowedTools "WebSearch,WebFetch"` | 600s |
| **Macro Compass** (`tools/macro_compass_report.py`) | Claude | 研究員 A `--model opus`；研究員 B（第二視角）+ council `--model sonnet` | `--effort xhigh` | `--allowedTools "WebSearch,WebFetch"` | A 7200s (2h) / B 900s / council 600s |
| **Theme curation** (`tools/curate_themes_pipeline.py`) | Claude | `--model sonnet` | `--effort xhigh` | `--allowedTools "WebSearch,WebFetch" --output-format json` | 420s/單題材 |

**⚠️ `--effort` 強制**：`claude -p` **不繼承** `~/.claude/settings.json` 的 `effortLevel`（即使設 max 也 0 reasoning tokens）— 必須 CLI 顯式帶 `--effort`。Haiku 例外（不開 thinking）。

### CTA 模型與推理強度

僅既有四檔 ET0945 與 ET1845 的型號、強度、分工及週額處理依[兩場派工指引](cta-watch/model_router/README.md)。Fable 週額確認用滿才啟用 Astra 與 AGY，重置後新批次恢復。AGY 週額用滿先評估協作必要性與 Opus 適用性，保留未完成旗艦工作。其他任務仍依本節。

- [CTA 工作](cta-research.md)可同時用兩家最新、能力最強且已獲授權的研究模型。開始前分別核對供應商與目前工具實際提供的版本和推理級別。在 ORCA 可用 `orca agent models --agent codex --json` 和 `orca agent models --agent claude --json`。核對指定模型的 `efforts`，不可只取清單第一項、預設值或依版本數字跨系列比較。
- 2026-12-12 在 ORCA 核對的範例為 Codex `gpt-6.3-astra` 搭配 `ultra`，Claude Code `claude-fable-5-2` 搭配 `max`。Astra 指定 `ultra`，不得降為 `max`。`persistent` 是持續工作模式。Claude 的聊天模式與 CLI 的 `--effort` 分開核對。後繼旗艦依工具支援的最高推理級別選用。既有排程若固定型號，另核對已儲存參數，升版依排程授權辦理。
- 兩家可分工，沒有固定主備順序。模型或最高級別不可用時揭露受影響的工作與尚未驗證處，不自動降低等級或冒稱雙方已查核。Claude 工作因工作階段限額暫停時保留進度，等額度恢復再續做，改派需另獲授權。只在既有授權和額度內執行。
- 本列限 CTA，其他模組及網頁端呼叫維持各自設定。

**How to apply**:

- New call → pick from table；model + effort + timeout 必須照表
- Grep before changing — `claude.*-p` / `--model` / `--effort`
- AI Report 必須 Opus 4.8 1M + effort max + `--allowedTools "*"`
- No `timeout=None` — 一律明確秒數
- 新增 codex / OpenAI / 其他 provider → 先在此表加列 + 註明 fallback 順序

> 設計緣由（Opus/Sonnet/Haiku 分工、Gemini 撤除史、codex A/B 結果）見 Claude memory `feedback_llm_usage_rules`。
