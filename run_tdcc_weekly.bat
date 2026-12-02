REM ============================================================
REM  StockAnalyzer TDCC 1-5 Weekly Download - Windows Task Scheduler
REM
REM  Schedule: Weekly Saturday 08:00 (TDCC updates Friday night, Sat early morning)
REM  Purpose:  Accumulate TDCC shareholding distribution history
REM            (TDCC OpenAPI only gives latest week, so must self-archive)
REM
REM  Setup:
REM    1. Win+R -> taskschd.msc
REM    2. Create Basic Task -> "StockAnalyzer TDCC Weekly"
REM    3. Trigger: Weekly, Saturday, 08:00
REM    4. Action: Start a program
REM       Program: C:\GIT\StockAnalyzer\run_tdcc_weekly.bat
REM       Start in: C:\GIT\StockAnalyzer
REM    5. Conditions: uncheck "Start only if on AC power"
REM    6. Settings: check "Run task as soon as possible after missed"
REM ============================================================

cd /d C:\GIT\StockAnalyzer

set PYTHONIOENCODING=utf-8
set "SA_JOB_LOG=tdcc_weekly.log"
set "SA_JOB_EXIT=0"
set "SA_FAILED_STAGES="

if exist tdcc_weekly_prev.log del tdcc_weekly_prev.log
if exist tdcc_weekly.log ren tdcc_weekly.log tdcc_weekly_prev.log

call :log "TDCC weekly download started"

call "%~dp0tools\run_logged_stage.bat" tools/tdcc_shareholding.py
set PY_EXIT=%ERRORLEVEL%

call :log "TDCC weekly download finished (exit=%PY_EXIT%)"

REM ============================================================
REM  BL-4: weekly_chip_report (4 top-10 boards: consec buy/sell days + weekly amount)
REM  Independent stage; runs even if TDCC failed (uses own data source)
REM ============================================================
call :log "Weekly chip report started"
REM Discord push code removed entirely 2026-07-06 (was disabled since 2026-06-29).
call "%~dp0tools\run_logged_stage.bat" tools/weekly_chip_report.py
set CHIP_EXIT=%ERRORLEVEL%
call :log "Weekly chip report finished (exit=%CHIP_EXIT%)"

if not "%CHIP_EXIT%"=="0" (
    call :log "[FAIL] weekly_chip_report FAILED exit=%CHIP_EXIT%"
)

REM ============================================================
REM  Chip history margin / short_sale: MOVED to run_scanner.bat (daily)
REM  on 2026-08-27. Nothing runs here anymore.
REM
REM  They lived on this weekly slot since 2026-05-02 for one reason only:
REM  TPEX stocks went through FinMind per-stock (913 stocks x 1.2s =
REM  ~18min per dataset), which is too slow for a daily chain. Both now
REM  use TPEX by-date batch endpoints -- margin_bal_result.php (2026-06-29)
REM  and margin_sbl_result.php (2026-08-27) -- so a full resume run is ~13s.
REM
REM  Weekly cadence had left both up to 3 trading days behind while TWSE
REM  and TPEX publish daily. Do NOT re-add them here: a second --resume
REM  per week is wasted requests, and the daily chain already covers the
REM  Saturday catch-up.
REM ============================================================

REM Foreign holding ratio for the 23 TW0050_FIXED_UNIVERSE tickers that
REM systemic_chip Group A foreign_holding uses. These *_shareholding_chip.csv rode in
REM the QM/Value scan (stopped 56dcc6c 2026-05-23) so froze; ~23 FinMind calls weekly.
call :log "Foreign holding ratio (23-universe) refresh started"
call "%~dp0tools\run_logged_stage.bat" tools/refresh_foreign_holding.py
call :log "Foreign holding ratio refresh done"

echo. >> tdcc_weekly.log
REM Return nonzero if any weekly stage failed.
if not "%SA_JOB_EXIT%"=="0" call :log "[DEGRADED] Failed stages:%SA_FAILED_STAGES%"
exit /b %SA_JOB_EXIT%

REM ISO-8601 timestamped log line; %~1 = message (see AGENTS.md ASCII-only rule)
:log
for /f "delims=" %%i in ('python -c "import datetime;print(datetime.datetime.now().isoformat())"') do set TS=%%i
echo [%TS%] %~1 >> tdcc_weekly.log
goto :eof
