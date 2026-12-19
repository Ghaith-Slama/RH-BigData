@echo off
REM RH-BigData ETL Execution Wrapper
REM This script activates the virtual environment and runs the ETL pipeline

cd /d "C:\Users\user\Desktop\RH-BigData"

REM Set Python encoding to UTF-8
set PYTHONIOENCODING=utf-8

REM Activate virtual environment and run ETL
call .venv\Scripts\activate.bat
python automation\run_full_etl.py

REM Check exit code
if %ERRORLEVEL% NEQ 0 (
    echo ETL execution failed with exit code %ERRORLEVEL%
    exit /b %ERRORLEVEL%
)

echo ETL execution completed successfully
exit /b 0
