# LLM Usage Rules (mandatory)

任何呼叫 Claude CLI / LLM SDK 的程式碼必讀（route 自 `AGENTS.md`）。

| Module | LLM | model flag | effort | extra flag | timeout |
|---|---|---|---|---|---|
| **CTA 研究與追蹤**（含更新、重算、稽核） | Codex 與 Claude 可並行 | Codex `--model <當期旗艦 ID>`，Claude Code `--model fable`（先核對解析版本） | Astra `-c model_reasoning_effort=ultra`，Fable `--effort max` | 各用獨立上下文，權限依任務 | 直接呼叫 CLI 時各 7200s，ORCA 原生工作依主機設定 |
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

### 主控會話的額度平衡

開發、研究、審查及追蹤的主控會話，在每次新派工、接續與獲准重試前重查訂閱。只查有權使用、符合任務等級的候選者。此規則不新增跨供應商授權，不改網頁、批次工具的固定呼叫、排程主控、隔離要求或獨立驗收。不得加購、切帳戶、改用另計費 API 或降級。

從專案根目錄執行[唯讀額度工具](../../tools/model_quota.py)。下例適用已授權三家、且確認 Claude 旗艦對應 Fable 週窗的工作。依實際候選縮減供應商參數。無專屬週窗時省略 `--claude-pool`，有專屬週窗時必須另核對對應名稱，不可套用舊別名。

```powershell
python -I -B tools/model_quota.py codex claude gemini --claude-pool fableWeekly
```

工具唯讀 ORCA 主機訂閱和 `agy usage` 的 Gemini Models。只輸出百分比、時間、狀態及工作量比重，不選型、不派工、不更改任何帳戶。每組啟動前核對登入、計費、額度、最高強度和工具權限。執行中核對限額事件，長工作查進度時及結束後重查。較新的明確拒絕優先於舊快取。依序處理各家狀態。

1. **五小時已用 100%（session_takeover）**　確認 300 分鐘視窗已滿或該窗明確拒絕時，立即停止所有共用該窗的新呼叫。當前主控會話自動接手原分給該窗的未啟動及未完成項，不等重置、不重試、不再轉派。此項優先於週停派，重置時間未明也先接手。單憑 429、估計或接近用滿不能認定滿額。
2. **每週已用至少 85%（weekly_stop）**　Codex、Claude、Gemini 一律保留 15%。整體週窗達線停該家，模型專屬週窗達線只停受影響的模型。未完且可互換的項目分給其他已獲授權的合格供應商。無人可派時由主控完成可做項目。
3. **資料待核（unknown）**　結束碼 2 表示部分讀值缺失、失效或不適用，逐家核實官方用量及付費狀態，不能視為零用量。其餘有效讀數可用。方案確實不提供五小時窗時只用週窗。結束碼 0 仍須逐家查狀態。
4. **可分配（available）**　各適用週窗取 `(85 − 已用百分比) ÷ max(距重置天數, 1)` 的最小值為每日可用百分點。再乘五小時剩餘比例，無此限制時不折減。權重正規化為可調工作量的目標占比 `share_pct`。按近期同類工作量估計每組大小，資料不足先按等份。每次將下一整組交給距目標工作量缺口最大的合格者，計入已派組、同時在途及預估消耗。預計會超出保留線者不新增該組。調整候選後重算，禁止固定比例、為平衡重跑或以 token 數冒充扣額。

保留成功組、原始回執與在途工作，避免重複處理。原任務留下觀察時間、適用視窗、比例、停派、接手和重置依據。重置後必須取得新讀數才可恢復，跨場次沿用仍有效的停派。主控不自充另一家或獨立審查者。若主控也因共用限額無法繼續，保留進度及缺口，能回報時說明。

### CTA 模型與推理強度

僅既有四檔 ET0945 與 ET1845 依[兩場會話直接派工](cta-watch/model_router/README.md)在 Codex、Claude 與 Gemini 中動態分配合格工作。兩場不套用固定型號與腳本派工。其餘 CTA 任務依本節的供應商授權和[額度平衡](#主控會話的額度平衡)。

- [CTA 工作](cta-research.md)可同時用兩家最新、能力最強且已獲授權的研究模型。開始前分別核對供應商與目前工具實際提供的版本和推理級別。在 ORCA 可用 `orca agent models --agent codex --json` 和 `orca agent models --agent claude --json`。核對指定模型的 `efforts`，不可只取清單第一項、預設值或依版本數字跨系列比較。
- 2026-12-12 在 ORCA 核對的範例為 Codex `gpt-6.3-astra` 搭配 `ultra`，Claude Code `claude-fable-5-2` 搭配 `max`。Astra 指定 `ultra`，不得降為 `max`。`persistent` 是持續工作模式。Claude 的聊天模式與 CLI 的 `--effort` 分開核對。後繼旗艦依工具支援的最高推理級別選用。既有排程若固定型號，另核對已儲存參數，升版依排程授權辦理。
- 兩家可分工，沒有固定主備順序。模型或最高級別不可用時揭露受影響的工作與尚未驗證處，不自動降低等級或冒稱雙方已查核。Claude 也適用五小時用滿由主控立即接手的規則，未辨明的限制先停該呼叫查證。
- 本列限 CTA，其他模組及網頁端呼叫維持各自設定。

**How to apply**:

- New call → pick from table；model + effort + timeout 必須照表
- Grep before changing — `claude.*-p` / `--model` / `--effort` / `run_claude(`
- AI Report 必須最新 Opus（`opus` alias）+ effort max + `--allowedTools "*"`
- No `timeout=None` — 一律明確秒數
- 新增 codex / OpenAI / 其他 provider → 先在此表加列 + 註明 fallback 順序

> 設計緣由（Opus/Sonnet/Haiku 分工、Gemini 撤除史、codex A/B 結果）見 Claude memory `feedback_llm_usage_rules`。
