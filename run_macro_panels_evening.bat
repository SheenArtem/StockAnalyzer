@echo off
REM ============================================================
REM  Macro Panels Evening - Windows Task Scheduler
REM
REM  Schedule: TUE-SAT 17:30 TW time (after TWSE/TPEX 17:00 publishes
REM            three-institution daily totals). Plus 18:30 backup.
REM
REM  Purpose: Daily refresh of TW-side macro panels backing
REM           macro_dashboard. Splits from afterclose so heavy I/O
REM           (TWSE ZIP, FinMind 90d window, NDC API) does not
REM           block the 14:35 TAIFEX archive path.
REM
REM    1. fetch_institutional_total --days 30  : TW three-major daily
REM    1b. fetch_futures_institutional         : TAIFEX TXF 3-major daily
REM                                              (feeds dawn systemic_chip Group A)
REM    2. fetch_aaii_sentiment                 : weekly Thursday XLS
REM    3. fetch_tw_lei_panel                   : monthly NDC LEI
REM    4. build_valuation_panel (incremental)  : monthly TWSE PE
REM    5. refresh_universe_prices              : per-stock price CSV (evening
REM       fetch added 2026-06-11: the 00:28 scanner fetch hits a recurring
REM       yfinance artifact where the just-closed day bar comes back
REM       Close=NaN for ~1900 names and is dropped by the NaN guard ->
REM       data_cache stuck at T-2, tw_breadth stuck at T-2. Same fetch at
REM       17:30 returns valid closes (verified 2026-06-11). Midnight scanner
REM       run stays as backfill second pass.)
REM    6. build_tw_breadth                     : same-day breadth rows
REM    7. build_systemic_chip_panel            : same-day TWII close ->
REM       market-level (twii_dist_ma*) + Group C/A are T-0 by 17:30;
REM       margin (20:00) + per-stock chip CSV groups stay T-1 until the
REM       dawn rebuild. Net: dashboard market-level tile fresh same evening.
REM
REM  ASCII-only per project rule. CJK in REM/echo is silent killer
REM  under CP950.
REM
REM  Setup (2-trigger fault tolerance, same task):
REM    a) 17:30 (primary, after TWSE 17:00 publish)
REM    b) 18:30 (backup, covers brief TWSE 503 / maintenance)
REM
REM  PowerShell one-shot (admin):
REM    $bat = "C:\GIT\StockAnalyzer\run_macro_panels_evening.bat"
REM    $action = New-ScheduledTaskAction -Execute $bat `
REM        -WorkingDirectory "C:\GIT\StockAnalyzer"
REM    $trigs = @(
REM      New-ScheduledTaskTrigger -Weekly -DaysOfWeek Tue,Wed,Thu,Fri,Sat -At 17:30
REM      New-ScheduledTaskTrigger -Weekly -DaysOfWeek Tue,Wed,Thu,Fri,Sat -At 18:30
REM    )
REM    Register-ScheduledTask -TaskName "StockAnalyzer Macro Panels Evening" `
REM        -Action $action -Trigger $trigs -RunLevel Highest
REM ============================================================

cd /d C:\GIT\StockAnalyzer

set PYTHONIOENCODING=utf-8
set "SA_JOB_LOG=macro_panels.log"
set "SA_JOB_EXIT=0"
set "SA_FAILED_STAGES="

call :log "Macro panels evening starting"

call :log "[stage]Institutional total (TW 3 majors, FinMind --days 30)"
call "%~dp0tools\run_logged_stage.bat" tools\fetch_institutional_total.py --days 30

call :log "[stage]Futures institutional (TAIFEX TXF 3 majors, feeds systemic_chip Group A)"
call "%~dp0tools\run_logged_stage.bat" tools\fetch_futures_institutional.py

call :log "[stage]AAII sentiment (weekly Thursday XLS)"
call "%~dp0tools\run_logged_stage.bat" tools\fetch_aaii_sentiment.py

call :log "[stage]TW LEI panel (NDC monthly)"
call "%~dp0tools\run_logged_stage.bat" tools\fetch_tw_lei_panel.py

call :log "[stage]Valuation panel (TWSE PE incremental + Buffett)"
call "%~dp0tools\run_logged_stage.bat" tools\build_valuation_panel.py

call :log "[stage]Universe price refresh (evening pass, avoids midnight yfinance NaN-Close)"
call "%~dp0tools\run_logged_stage.bat" tools\refresh_universe_prices.py

call :log "[stage]TW breadth panel (same-day rows)"
call "%~dp0tools\run_logged_stage.bat" tools\build_tw_breadth.py

call :log "[stage]Systemic chip panel (same-day TWII close for market-level tile)"
call "%~dp0tools\run_logged_stage.bat" tools\build_systemic_chip_panel.py

call :log "Macro panels evening done"

REM Finish all stages and expose any failure to Task Scheduler.
if not "%SA_JOB_EXIT%"=="0" call :log "[DEGRADED] Failed stages:%SA_FAILED_STAGES%"
exit /b %SA_JOB_EXIT%

REM ISO-8601 timestamped log line; %~1 = message (see AGENTS.md ASCII-only rule)
:log
for /f "delims=" %%i in ('python -c "import datetime;print(datetime.datetime.now().isoformat())"') do set TS=%%i
echo [%TS%] %~1 >> macro_panels.log
goto :eof
