@echo off
python %* >> "%SA_JOB_LOG%" 2>&1
set "SA_STAGE_EXIT=%ERRORLEVEL%"
if not "%SA_STAGE_EXIT%"=="0" (
    set "SA_JOB_EXIT=1"
    set "SA_FAILED_STAGES=%SA_FAILED_STAGES% %~1"
    echo [FAIL] %~1 exited %SA_STAGE_EXIT% >> "%SA_JOB_LOG%"
)
exit /b %SA_STAGE_EXIT%
