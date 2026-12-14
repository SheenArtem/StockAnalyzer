@echo off
REM ============================================================
REM  StockAnalyzer Auto Scanner - Windows Task Scheduler
REM
REM  Schedule: DAILY 00:00 -- every day, including Sun/Mon (registered as a
REM            Daily trigger since 2026-04-11; the "TUE-SAT" label this comment
REM            used to claim never matched the actual trigger).
REM
REM  Why DAILY: market, breadth, sentiment, news, and archival panels use their
REM  own date/dedup guards. Non-trading-day reruns are safe, and a daily trigger
REM  avoids gaps after holidays or scheduler downtime.
REM
REM  History: MON-FRI 22:00 -> 00:00 on 2026-04-25 when YT sync was folded in.
REM
REM  Setup:
REM    1. Win+R -> taskschd.msc
REM    2. Create Basic Task -> "StockAnalyzer Scanner"
REM    3. Trigger: Daily, recur every 1 day, 00:00 (see "Why DAILY" above)
REM    4. Action: Start a program
REM       Program: C:\GIT\StockAnalyzer\run_scanner.bat
REM       Start in: C:\GIT\StockAnalyzer
REM    5. Conditions: uncheck "Start only if on AC power"
REM    6. Settings: check "Run task as soon as possible after missed"
REM
REM  NOTE: This file must be ASCII-only (no CJK chars) to avoid cmd.exe
REM  cp950/UTF-8 encoding errors that previously corrupted exit codes
REM  (e.g. exit=9009 on 2026-04-20 was caused by mangled Chinese REM lines).
REM ============================================================

cd /d C:\GIT\StockAnalyzer

REM Force UTF-8 for Python I/O (prevents cp950 UnicodeDecodeError on emoji output)
set PYTHONIOENCODING=utf-8
set "SA_JOB_LOG=scanner.log"
set "SA_JOB_EXIT=0"
set "SA_FAILED_STAGES="

REM Task Scheduler may not inherit the per-user CLI install directory.
if exist "%USERPROFILE%\.local\bin\claude.exe" set "PATH=%USERPROFILE%\.local\bin;%PATH%"

REM 2026-04-20: MOPS WAF banned local IP; --no-mops CLI flag forced FinMind path.
REM 2026-05-02: removed --no-mops; 2026-05-05 scanner hang 8h18m -> circuit breaker
REM rewrite (commit 8012241) + sticky-disable 3 trips/day.
REM 2026-05-05 demote: cache_manager USE_MOPS default flipped to false. MOPS only
REM useful on ~16 refresh-peak days/year (quarterly deadlines + monthly revenue
REM announce) but those are exactly the trip-prone days. FinMind 600/hr handles
REM peak load in ~3.5h. mops_fetcher.py + probe kept as opt-in (set USE_MOPS=true
REM to reactivate). Probe stage removed from this BAT (no point if default off).

REM Rotate log: keep only previous + current
if exist scanner_prev.log del scanner_prev.log
if exist scanner.log ren scanner.log scanner_prev.log

REM Log start time
call :log "Scanner started"

REM ------------------------------------------------------------
REM E1 YT sync: fetch transcripts + LLM extract + build panel.
REM Runs FIRST so downstream scanner stages (QM push) can consume fresh
REM sector_tags_dynamic.parquet. Continue on failure; degraded stages propagate to the final status.
REM Late-upload shows (after 00:00 cutoff) will be captured on next day's run.
REM Added 2026-04-25, replaces standalone run_yt_sync.bat scheduled task.
REM ------------------------------------------------------------
call :log "YT sync Stage 1 fetch starting"
call "%~dp0tools\run_logged_stage.bat" tools\fetch_yt_transcripts.py --end 3
set YT_EC1=%ERRORLEVEL%
call :log "YT sync Stage 1 done (exit=%YT_EC1%)"

call :log "YT sync Stage 2 extract starting"
call "%~dp0tools\run_logged_stage.bat" tools\extract_yt_sector_tags.py --all
set YT_EC2=%ERRORLEVEL%
call :log "YT sync Stage 2 done (exit=%YT_EC2%)"

call :log "YT sync Stage 3 panel starting"
call "%~dp0tools\run_logged_stage.bat" tools\build_yt_sector_panel.py
set YT_EC3=%ERRORLEVEL%
call :log "YT sync done (EC1=%YT_EC1% EC2=%YT_EC2% EC3=%YT_EC3%)"

REM ------------------------------------------------------------
REM Brokerage YT sync (added 2026-05-21, DISABLED 2026-05-22 per user request):
REM Taiwan brokerage analyst channels (Moore 8 + Yuanta 1).
REM Disabled to reduce codex/Sonnet LLM usage ahead of 6/15 SDK Credit pool switch.
REM Manual trigger still works:
REM   run_yt_brokerage_sync.bat
REM   python tools\fetch_yt_brokerage.py --end 3
REM   python tools\extract_yt_brokerage.py --all
REM   python tools\build_yt_brokerage_panel.py
REM To re-enable scheduled run: remove the "goto skip_brokerage_yt" line below.
REM ------------------------------------------------------------
goto skip_brokerage_yt
call :log "Brokerage YT sync Stage 1 fetch starting"
python tools\fetch_yt_brokerage.py --end 3 >> scanner.log 2>&1
set BYT_EC1=%ERRORLEVEL%
call :log "Brokerage YT Stage 1 done (exit=%BYT_EC1%)"

call :log "Brokerage YT Stage 2 extract starting"
python tools\extract_yt_brokerage.py --all >> scanner.log 2>&1
set BYT_EC2=%ERRORLEVEL%
call :log "Brokerage YT Stage 2 done (exit=%BYT_EC2%)"

call :log "Brokerage YT Stage 3 panel starting"
python tools\build_yt_brokerage_panel.py >> scanner.log 2>&1
set BYT_EC3=%ERRORLEVEL%
call :log "Brokerage YT done (EC1=%BYT_EC1% EC2=%BYT_EC2% EC3=%BYT_EC3%)"
:skip_brokerage_yt

REM ------------------------------------------------------------
REM RAG #4 Path A POC removed 2026-05-01: verdict MARGINAL +0.074 (N=1 TSMC),
REM both yt-dlp + youtube-transcript-api hit YT timedtext IP throttle (~10
REM calls/session) so N=5 scale-up is structurally fragile. POC closed; tools
REM in tools\rag_fetch_yt_earnings.py + rag_embed_yt_earnings.py +
REM rag_compare_yt_vs_pdf.py kept for reference. Existing TSMC YT chunks in
REM chromadb (142 from Q4 2025) preserved.
REM ------------------------------------------------------------

REM ------------------------------------------------------------
REM News theme discovery (2026-05-01 Phase 0 Commit 1: dual-write):
REM UDN money RSS direct + cnyes JSON API -> Claude Sonnet batch extract.
REM Dual-write storage (Phase 0 6/6 done 2026-05-01):
REM   - data_cache/news_archive/YYYY-MM/articles.parquet (new SoT, permanent)
REM   - data/news_themes.parquet (legacy, 30d TTL, kept permanently as backup +
REM     reader fallback for graceful degradation; Robustness > cleanliness)
REM POC accuracy ~95% strict (Day 1-3 audit, commit de836ba).
REM Continue on failure; the final job status includes the failed stage.
REM ------------------------------------------------------------
call :log "News theme extract starting"
call "%~dp0tools\run_logged_stage.bat" tools\news_theme_extract.py
set NEWS_EC=%ERRORLEVEL%
call :log "News theme extract done (exit=%NEWS_EC%)"

REM ------------------------------------------------------------
REM News flow anomaly detection (Phase 1 #4).
REM Added 2026-05-02: today >= 3 articles AND >= 3x 7d_avg per ticker.
REM Council BLOCKER #7: informational only, NOT in scanner ranking.
REM Continue on failure; the final job status includes the failed stage.
REM ------------------------------------------------------------
call :log "News flow anomaly starting"
call "%~dp0tools\run_logged_stage.bat" tools\news_flow_anomaly.py
call :log "News flow anomaly done"

REM ------------------------------------------------------------
REM Theme momentum (Phase 1 #5).
REM Added 2026-05-02: theme heating (today>=3 AND ratio>=2x) / cooling
REM (30d_avg>=3 AND today=0). Council BLOCKER #7: informational only.
REM Continue on failure; the final job status includes the failed stage.
REM ------------------------------------------------------------
call :log "Theme momentum starting"
call "%~dp0tools\run_logged_stage.bat" tools\theme_momentum.py
call :log "Theme momentum done"

REM ------------------------------------------------------------
REM ATM PUT premium archiver (hedge cost daily snapshot).
REM Added 2026-05-05: TXO near-month ATM PUT premium + 5%% OTM put skew.
REM Writes 1 row/day to data/sentiment/atm_put_premium.parquet to accumulate
REM baseline (need >= 30 trading days for z-score / threshold logic later).
REM Replaces ad-hoc get_opt.py.
REM Continue on failure; the final job status includes the failed stage.
REM ------------------------------------------------------------
call :log "ATM PUT premium archive starting"
call "%~dp0tools\run_logged_stage.bat" tools\fetch_atm_put_premium.py
call :log "ATM PUT premium archive done"

REM ------------------------------------------------------------
REM Mini/Major futures OI ratio archiver (retail positioning proxy).
REM Added 2026-05-05: MTX (mini, retail-heavy) vs TXF (major, institutional)
REM near-month OI ratio. Writes 1 row/day to
REM data/sentiment/minifutures_ratio.parquet for baseline accumulation
REM (need >= 30 trading days for z-score / threshold logic).
REM Continue on failure; the final job status includes the failed stage.
REM ------------------------------------------------------------
call :log "Minifutures ratio archive starting"
call "%~dp0tools\run_logged_stage.bat" tools\fetch_minifutures_ratio.py
call :log "Minifutures ratio archive done"

REM ------------------------------------------------------------
REM Options institutional OI archiver (TXO 3-institution call/put OI).
REM Added 2026-05-05: foreign/trust/dealer x call/put net OI.
REM Source switched 2026-05-09: FinMind TaiwanOptionInstitutionalInvestors
REM (TAIFEX callsAndPutsDate GET ignored date param + only kept ~2yr).
REM Writes 1 row/day to data/sentiment/options_institutional.parquet
REM for inst_pc_oi_skew baseline (>= 30 trading days for z-score).
REM Continue on failure; the final job status includes the failed stage.
REM ------------------------------------------------------------
call :log "Options institutional archive starting"
call "%~dp0tools\run_logged_stage.bat" tools\fetch_options_institutional.py
call :log "Options institutional archive done"

REM MOPS probe stage removed 2026-05-05 (USE_MOPS default flipped to false).
REM To reactivate: set USE_MOPS=true and restore tools\mops_probe.py invocation here.

REM ------------------------------------------------------------
REM RF-1 cache consistency check: detect fundamental_cache vs backtest drift.
REM On drift, --fix runs aggregate repair (non-blocking for scan).
REM Added 2026-04-21: guard against VF-VC type events.
REM ------------------------------------------------------------
call :log "Monthly revenue catch-up starting"
call "%~dp0tools\run_logged_stage.bat" tools\ensure_monthly_revenue.py
set REVENUE_EC=%ERRORLEVEL%
call :log "Monthly revenue catch-up done (exit=%REVENUE_EC%)"

call :log "RF-1 consistency check starting"
call "%~dp0tools\run_logged_stage.bat" tools\rf1_cache_consistency_check.py --fix
call :log "RF-1 consistency check done"

REM ------------------------------------------------------------
REM VF-G4 shadow run: log daily market regime for post-hoc volatile-only analysis.
REM Added 2026-04-21: no scanner logic change; feeds shadow_regime_analysis.py.
REM ------------------------------------------------------------
call :log "Market regime logger starting"
call "%~dp0tools\run_logged_stage.bat" tools\market_regime_logger.py
call :log "Market regime logger done"

REM Run QM + Value (TW only) -- VF-VC P3-b live 2026-04-20.
REM Value weights 30/25/30/15/0 (V_rev_heavy, WF 24 quarters 15 beats V_live 63%).
REM Chain: QM skips tracking; Value runs tracking last.
REM --regime-filter: VF-G4 DRY-RUN logs today's regime vs volatile filter
REM (audit only, does not drop picks).
REM --notify flag + Discord code removed entirely 2026-07-06 (Discord retired).
REM
REM DISABLED 2026-05-23 per user request: QM + Value scanner downgraded to
REM informational only.
REM qm_result.json and value picks no longer refresh daily, UI may show stale data
REM but no active scheduled trading path consumes them.
REM To re-enable: remove the "goto skip_qm_value_scan" line below.
set PY_EXIT_QM=SKIP
set PY_EXIT_VAL=SKIP
goto skip_qm_value_scan
python scanner_job.py --mode qm --market tw --no-tracking --regime-filter volatile --push >> scanner.log 2>&1
set PY_EXIT_QM=%ERRORLEVEL%

python scanner_job.py --mode value --market tw --regime-filter volatile --push >> scanner.log 2>&1
set PY_EXIT_VAL=%ERRORLEVEL%
:skip_qm_value_scan

REM US Value scan removed 2026-04-22 after VF-Value-ex2 EDGAR walk-forward D reverse
REM (F>=8 alpha -10%% annualized on 52K panel). US signals unvalidated -- restore
REM when US QM/Value VF verification completes with A/B-grade signals.

REM Take worst exit code (SKIP sentinel treated as success)
set PY_EXIT=0
if not "%PY_EXIT_QM%"=="0" if not "%PY_EXIT_QM%"=="SKIP" set PY_EXIT=%PY_EXIT_QM%
if not "%PY_EXIT_VAL%"=="0" if not "%PY_EXIT_VAL%"=="SKIP" set PY_EXIT=%PY_EXIT_VAL%

REM ------------------------------------------------------------
REM Mode D Phase 2 Wave 2/3 pipeline (2026-04-25):
REM   1. Step-A engine -> daily_alerts.json (forced/suggested/info)
REM   2. Paper trade engine -> open_trades.json + trade_log.jsonl
REM Best-effort: failures do not affect scanner exit code.
REM
REM DISABLED 2026-05-23 per user request: Mode D + paper trade engine downgraded
REM to informational only.
REM open_trades.json + trade_log.jsonl no longer refresh daily, Mode D UI may show
REM stale data.
REM To re-enable: remove the "goto skip_mode_d" line below.
REM ------------------------------------------------------------
goto skip_mode_d
call :log "Step-A engine starting"
python tools\step_a_engine.py >> scanner.log 2>&1
call :log "Step-A engine done"

call :log "Paper trade engine starting"
python tools\paper_trade_engine.py >> scanner.log 2>&1
call :log "Paper trade engine done"
:skip_mode_d

REM ------------------------------------------------------------
REM Strong stocks daily report (PDF mimicking the user-supplied template).
REM Added 2026-05-07: 3-stage pipeline using qm_result.json as source.
REM   1. strong_stocks_daily.py    -- enrich + bucket (Top 15 twse / Top 15 tpex)
REM   2. strong_stocks_ai_analysis.py -- Claude Opus + 5d local news + WebSearch (2026-05-14)
REM   3. strong_stocks_render.py   -- Jinja2 HTML + Playwright PDF
REM Output: data\strong_stocks_reports\YYYY-MM-DD.{html,pdf}
REM Continue on failure; the final job status includes the failed stage.
REM ------------------------------------------------------------
REM DISABLED 2026-05-23 per user request: Stage 2 + 3 already disabled 2026-05-21
REM (Opus 6/15 billing cut), Stage 1 (data enrich only) is orphaned with no
REM downstream consumer, so stopped together.
REM To re-enable: remove the "goto skip_strong_stocks_all" line below.
set SS_EC1=SKIP
goto skip_strong_stocks_all
call :log "Strong stocks Stage 1 enrich+bucket starting"
python tools\strong_stocks_daily.py >> scanner.log 2>&1
set SS_EC1=%ERRORLEVEL%
call :log "Strong stocks Stage 1 done (exit=%SS_EC1%)"
:skip_strong_stocks_all

REM DISABLED 2026-05-21 per user request: save Agent SDK Credit quota (Anthropic billing split effective 2026-06-15).
REM Stage 2 (Opus AI analysis) + Stage 3 (HTML+PDF render) skipped.
REM Stage 3 also skipped because rendering without fresh AI commentary produces misleading PDF with stale text.
REM Manual trigger still works via:
REM   python tools\strong_stocks_ai_analysis.py
REM   python tools\strong_stocks_render.py
REM To re-enable scheduled run: remove the "goto skip_strong_stocks_ai" line below.
set SS_EC2=SKIP
set SS_EC3=SKIP
goto skip_strong_stocks_ai
call :log "Strong stocks Stage 2 AI analysis starting"
python tools\strong_stocks_ai_analysis.py >> scanner.log 2>&1
set SS_EC2=%ERRORLEVEL%
call :log "Strong stocks Stage 2 done (exit=%SS_EC2%)"

call :log "Strong stocks Stage 3 render starting"
python tools\strong_stocks_render.py >> scanner.log 2>&1
set SS_EC3=%ERRORLEVEL%
:skip_strong_stocks_ai
call :log "Strong stocks done (EC1=%SS_EC1% EC2=%SS_EC2% EC3=%SS_EC3%)"

REM Discord daily summary REMOVED 2026-07-06 (Discord retired; tool file deleted).
REM Was disabled since 2026-05-04. See git history for the stage block.

REM ------------------------------------------------------------
REM Shared market-data refresh for scans, dashboards, and research tools.
REM refresh_backtest_panels was added 2026-05-22 to fix pipeline staleness.
REM value_sim_indicators.parquet + ohlcv_tw.parquet + fwd_returns had no daily refresh job
REM (last manual refresh was 5 weeks ago, left indicators at 4/13 while {sid}_price.csv was 5/21).
REM Each run aggregates ~1000 csv -> parquet (~10s) + precompute indicators (~5 min)
REM + fwd_returns (~2 min). Total ~7 min.
REM ------------------------------------------------------------
REM Universe price refresh (RESTORED 2026-05-30).
REM Per-stock data_cache/{sid}_price.csv daily incremental update. This rode
REM INSIDE scanner_job.py --mode qm/value before 2026-05-23: commit 56dcc6c
REM disabled the QM/Value scan to save CPU/LLM, which silently froze the price
REM cache too (1740 CSVs stuck at 5/23) -- breadth and valuation
REM all went stale on old prices. Pure price fetch, no QM/Value scoring, no LLM.
REM Uses a batch market refresh with official EOD validation. It MUST run BEFORE
REM refresh_backtest_panels (which only AGGREGATES these CSVs into
REM ohlcv_tw.parquet) so downstream consumers see fresh, healthy prices.
REM ------------------------------------------------------------
call :log "Universe price refresh starting"
python tools\refresh_universe_prices.py >> scanner.log 2>&1
set PRICE_REFRESH_EXIT=%ERRORLEVEL%
if not "%PRICE_REFRESH_EXIT%"=="0" (
    call :log "[FAIL] Universe price refresh FAILED exit=%PRICE_REFRESH_EXIT%"
    if "%PY_EXIT%"=="0" set PY_EXIT=%PRICE_REFRESH_EXIT%
    goto skip_market_panels
)
call :log "Universe price refresh done (exit=0)"

REM Market breadth panel rebuild (RESTORED 2026-05-30). Reads the fresh
REM data_cache/*_price.csv above; feeds macro_dashboard "Market Breadth"
REM section (ADL / McClellan / new-high-low). build_tw_breadth.py was never
REM wired into any scheduler before, so it sat frozen at 2026-05-08. ~10s
REM local aggregate. The post-check requires a successful completion marker.
call :log "TW breadth panel starting"
python tools\build_tw_breadth.py >> scanner.log 2>&1
set BREADTH_EXIT=%ERRORLEVEL%
if not "%BREADTH_EXIT%"=="0" (
    call :log "[WARN] TW breadth panel FAILED exit=%BREADTH_EXIT%"
) else (
    call :log "TW breadth panel done (exit=0)"
)

REM ------------------------------------------------------------
REM Corporate-actions incremental sync (added 2026-08-11).
REM
REM Why this exists: the resume filter in build_corporate_actions is
REM per-STOCK, not per-DATE. Once a stock has any dividend row it is skipped
REM forever, so events happening AFTER it was fetched can never be picked up
REM -- and FinMind lags a day, so the nightly path always misses same-day
REM events. Proven 2026-08-11: all 5 of that day's ex-right events were
REM missing from the table while all 5 stocks were already in it (= all
REM skipped). Without this stage the gap accumulates forever; the only other
REM fix is --refetch-all, which re-runs the whole 3.3h market backfill.
REM
REM Cost: 1 TWSE call + 1 TPEX call, plus one FinMind call per OTC stock
REM with a gap (measured 0-3/day). Listed events need NO FinMind call at all
REM because TWT49U carries the before/reference/value-cut columns itself.
REM
REM MUST run BEFORE refresh_backtest_panels: the event table is that panel's
REM upstream once cumulative_factor is wired in (Path B, see
REM docs/agent/data-sources.md).
REM
REM Best-effort: a flaky official endpoint must not break the nightly chain.
REM But the done-marker is printed ONLY on the exit=0 path, so a PERSISTENT
REM failure is caught by verify_scan_stages. This is deliberately UNLIKE the
REM panel outlier scan (which prints on both paths because its exit=1 means
REM "found something" = working). Here exit=1 means both official calendars
REM failed = a real failure that nobody would otherwise see.
REM ------------------------------------------------------------
call :log "Corporate actions sync starting"
python tools\build_corporate_actions.py --sync-recent 10 >> scanner.log 2>&1
set CORPACT_EXIT=%ERRORLEVEL%
if not "%CORPACT_EXIT%"=="0" (
    call :log "[WARN] Corporate actions sync FAILED exit=%CORPACT_EXIT%"
) else (
    call :log "Corporate actions sync done (exit=0)"
)

call :log "Refresh backtest panels starting"
python tools\refresh_backtest_panels.py >> scanner.log 2>&1
set BACKTEST_PANELS_EXIT=%ERRORLEVEL%
if not "%BACKTEST_PANELS_EXIT%"=="0" (
    call :log "[FAIL] Refresh backtest panels FAILED exit=%BACKTEST_PANELS_EXIT%"
    if "%PY_EXIT%"=="0" set PY_EXIT=%BACKTEST_PANELS_EXIT%
    goto skip_market_panels
)
call :log "Refresh backtest panels done (exit=0)"

REM ------------------------------------------------------------
REM Panel price-outlier scan (added 2026-08-02).
REM Catches data corruption that every existing health check passes: 3666 had
REM its whole 2015-2022 history multiplied by 10000 (bogus Yahoo reverse split)
REM and sat there for 3+ years because every column was a positive, plausible
REM number. Zero API calls, panel-internal only. Must run AFTER the rebuild.
REM --fail-on A,B leaves out check C on purpose: C flags real crashes/spikes
REM too, so it is for human review, not a gate.
REM ------------------------------------------------------------
REM The done-marker is printed on BOTH paths on purpose. exit=1 means the scan
REM found corruption -- that is the scan working, not the stage failing. If the
REM marker were only on the exit=0 path, "found something" would look exactly
REM like "never ran" to verify_scan_stages.
call :log "Panel outlier scan starting"
python tools\scan_panel_price_outliers.py --fail-on A,B >> scanner.log 2>&1
set OUTLIER_EXIT=%ERRORLEVEL%
if not "%OUTLIER_EXIT%"=="0" call :log "[WARN] Panel outlier scan FOUND ISSUES - see scanner.log"
if %OUTLIER_EXIT% GEQ 2 set "SA_JOB_EXIT=1"
if %OUTLIER_EXIT% GEQ 2 set "SA_FAILED_STAGES=%SA_FAILED_STAGES% panel-outlier-scan"
call :log "Panel outlier scan done (exit=%OUTLIER_EXIT%)"

:skip_market_panels

REM ------------------------------------------------------------
REM US price cache unsettled-bar scan (added 2026-08-04).
REM Intraday snapshots were landing in data_cache/*_price.csv as if they were
REM closing bars, and the incremental update fetched only from the day AFTER
REM the last cached row -- so a bad bar stayed pinned forever, never refetched.
REM 475 files / 5951 rows were affected (MSFU 08-03 was off -1.7%, TSMX 07-28
REM off -3.4% for six days). Write path fixed in e95745a; this stage is
REM regression monitoring and should stay at 0 findings.
REM
REM Report only, NO --apply on purpose: auto-overwriting price data is too
REM risky. A split misclassified as an unsettled bar fabricates a fake gap
REM (DD briefly showed a +200% jump that way during the first repair pass).
REM
REM Placed AFTER :skip_market_panels because it reads data_cache CSVs, not the
REM rebuilt panel -- it must still run when the market-panel block is skipped.
REM Safe at 00:00 TW (= US midday): bars for the in-progress US session are no
REM longer written to cache, so there is nothing unsettled to compare against.
REM ------------------------------------------------------------
REM Done-marker printed on BOTH paths, same reason as the panel scan above:
REM exit=1 means it FOUND something, which is the scan working, not a failure.
call :log "US cache bar scan starting"
python tools\scan_unsettled_cache_bars.py --fail-on unsettled,split >> scanner.log 2>&1
set UNSETTLED_EXIT=%ERRORLEVEL%
if not "%UNSETTLED_EXIT%"=="0" call :log "[WARN] US cache bar scan FOUND ISSUES - see scanner.log"
if %UNSETTLED_EXIT% GEQ 2 set "SA_JOB_EXIT=1"
if %UNSETTLED_EXIT% GEQ 2 set "SA_FAILED_STAGES=%SA_FAILED_STAGES% US-cache-comparison"
call :log "US cache bar scan done (exit=%UNSETTLED_EXIT%)"

REM ------------------------------------------------------------
REM Chip history resume (daily): institutional + margin + short_sale.
REM Added 2026-05-02: 5yr panel was one-shot backfill, no daily cron, so
REM weekly_chip_report (BL-4) was using stale data (cap 4/15). Daily resume
REM keeps institutional fresh for BL-4 at ~5-10s per run.
REM
REM 2026-08-27: margin + short_sale moved BACK here from run_tdcc_weekly.bat.
REM   They sat on the weekly slot only because TPEX went through FinMind
REM   per-stock (913 stocks x 1.2s = ~18min per dataset). Both now use TPEX
REM   by-date batch endpoints -- margin_bal_result.php (since 2026-06-29) and
REM   margin_sbl_result.php (2026-08-27, reconciled 809/809 = 100% against the
REM   FinMind-sourced rows) -- so a full resume run is ~13s, not ~18min.
REM   Weekly cadence had left both up to 3 trading days behind while
REM   TWSE/TPEX publish daily. Scanner runs 00:00, past the ~21:00 release,
REM   so each run picks up the previous trading day.
REM Run all three categories and preserve any failure in the final status.
REM ------------------------------------------------------------
call :log "Chip history resume starting"
call "%~dp0tools\run_logged_stage.bat" tools\chip_history_dl.py --dataset institutional --resume
set CHIP_INST_EXIT=%ERRORLEVEL%
call "%~dp0tools\run_logged_stage.bat" tools\chip_history_dl.py --dataset margin --resume
set CHIP_MARGIN_EXIT=%ERRORLEVEL%
call "%~dp0tools\run_logged_stage.bat" tools\chip_history_dl.py --dataset short_sale --resume
set CHIP_SBL_EXIT=%ERRORLEVEL%
call :log "Chip history resume done (inst=%CHIP_INST_EXIT% margin=%CHIP_MARGIN_EXIT% short_sale=%CHIP_SBL_EXIT%)"
if not "%CHIP_INST_EXIT%"=="0" call :log "[WARN] chip institutional resume FAILED exit=%CHIP_INST_EXIT%"
if not "%CHIP_MARGIN_EXIT%"=="0" call :log "[WARN] chip margin resume FAILED exit=%CHIP_MARGIN_EXIT%"
if not "%CHIP_SBL_EXIT%"=="0" call :log "[WARN] chip short_sale resume FAILED exit=%CHIP_SBL_EXIT%"

REM ------------------------------------------------------------
REM Earnings calendar fetch (News Initiative Phase 1 #2).
REM Added 2026-05-02: LLM parse moneylink HTML -> Sonnet extract -> parquet.
REM Forward calendar (~6 weeks ahead) for B4 [EARNINGS_CALENDAR] AI report.
REM Continue on failure; the final job status includes the failed stage.
REM ------------------------------------------------------------
call :log "Earnings calendar fetch starting"
call "%~dp0tools\run_logged_stage.bat" tools\earnings_calendar_fetch.py
call :log "Earnings calendar fetch done"

REM ------------------------------------------------------------
REM Auto-generate AI reports for QM office picks (top 3).
REM Added 2026-04-22 per user request: set-and-forget briefing ready by morning.
REM DISABLED 2026-04-29 per user request: cancel daily auto AI reports.
REM   To re-enable: remove the "goto skip_ai_reports" line directly below.
REM   All original logic preserved for easy revival.
REM ------------------------------------------------------------
REM (report_batch_failure.py Discord pinger deleted 2026-07-06; [FAIL] log lines
REM  below are the failure record now.)
goto skip_ai_reports
call :log "Auto AI reports smoke check starting"
python tools\auto_ai_reports.py --smoke >> scanner.log 2>&1
set AI_SMOKE_EXIT=%ERRORLEVEL%
if not "%AI_SMOKE_EXIT%"=="0" (
    call :log "[FAIL] auto_ai_reports smoke check FAILED exit=%AI_SMOKE_EXIT%"
    goto skip_ai_reports
)

call :log "Auto AI reports starting"
python tools\auto_ai_reports.py --n 3 --format md >> scanner.log 2>&1
set AI_RUN_EXIT=%ERRORLEVEL%
if not "%AI_RUN_EXIT%"=="0" (
    call :log "[FAIL] auto_ai_reports FAILED exit=%AI_RUN_EXIT%"
) else (
    call :log "Auto AI reports done (exit=0)"
)

:skip_ai_reports
REM Log end time (include python exit code so Task Scheduler shows non-zero on failure)
if not "%SA_JOB_EXIT%"=="0" call :log "[DEGRADED] Failed stages:%SA_FAILED_STAGES%"
if not "%SA_JOB_EXIT%"=="0" if "%PY_EXIT%"=="0" set PY_EXIT=%SA_JOB_EXIT%
call :log "Scanner finished (exit=%PY_EXIT%)"

REM ------------------------------------------------------------
REM Layer 4: post-check verifier.
REM Parses scanner.log to confirm every expected BAT echo marker fired
REM and that git push happened at least twice (QM + Value). Missing any
REM marker = silent scheduler failure -> loud log line + non-zero exit.
REM Non-zero exit here propagates to %PY_EXIT% so Task Scheduler sees it.
REM Added 2026-04-24 after CJK BAT incident.
REM ------------------------------------------------------------
python tools\verify_scan_stages.py >> scanner.log 2>&1
set POST_EXIT=%ERRORLEVEL%
if not "%POST_EXIT%"=="0" (
    call :log "[FAIL] verify_scan_stages reported failed or missing stages exit=%POST_EXIT%"
    REM Only promote post-check failure to PY_EXIT if scanner itself reported success
    REM (do not mask an already-failing scanner exit code).
    if "%PY_EXIT%"=="0" set PY_EXIT=%POST_EXIT%
)

echo. >> scanner.log
exit /b %PY_EXIT%

REM ISO-8601 timestamped log line; %~1 = message (see AGENTS.md ASCII-only rule)
:log
for /f "delims=" %%i in ('python -c "import datetime;print(datetime.datetime.now().isoformat())"') do set TS=%%i
echo [%TS%] %~1 >> scanner.log
goto :eof
