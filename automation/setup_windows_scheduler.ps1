# RH-BigData: Windows Task Scheduler Setup Script
# This script creates a scheduled task for automated ETL execution

param(
    [Parameter(Mandatory=$false)]
    [string]$TaskName = "RH-BigData-ETL",
    
    [Parameter(Mandatory=$false)]
    [ValidateSet("Daily", "Weekly", "OnDemand","Every5Minutes")]
    [string]$Frequency = "Daily",
    
    [Parameter(Mandatory=$false)]
    [string]$Time = "02:00",
    
    [Parameter(Mandatory=$false)]
    [ValidateSet("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")]
    [string]$DayOfWeek = "Monday"
)

Write-Host "========================================" -ForegroundColor Cyan
Write-Host "RH-BigData: Windows Task Scheduler Setup" -ForegroundColor Cyan
Write-Host "========================================" -ForegroundColor Cyan
Write-Host ""

# Get project root directory (parent of automation folder)
$ScriptPath = Split-Path -Parent $MyInvocation.MyCommand.Path
$ProjectRoot = Split-Path -Parent $ScriptPath

Write-Host "Project Root: $ProjectRoot" -ForegroundColor Yellow
Write-Host ""

# Verify project structure
$RequiredPaths = @(
    "$ProjectRoot\.venv\Scripts\python.exe",
    "$ProjectRoot\automation\run_full_etl.py",
    "$ProjectRoot\.env"
)

foreach ($Path in $RequiredPaths) {
    if (-not (Test-Path $Path)) {
        Write-Host "[ERROR] Required file not found: $Path" -ForegroundColor Red
        Write-Host "Please ensure the project is properly set up." -ForegroundColor Red
        exit 1
    }
}

Write-Host "[OK] Project structure validated" -ForegroundColor Green
Write-Host ""

# Create wrapper batch script
$BatchScriptPath = "$ProjectRoot\automation\run_etl_wrapper.bat"
$BatchContent = @"
@echo off
REM RH-BigData ETL Execution Wrapper
REM This script activates the virtual environment and runs the ETL pipeline

cd /d "$ProjectRoot"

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
"@

Set-Content -Path $BatchScriptPath -Value $BatchContent -Encoding ASCII
Write-Host "[OK] Created wrapper script: $BatchScriptPath" -ForegroundColor Green
Write-Host ""

# Task Scheduler configuration
$Action = New-ScheduledTaskAction -Execute "$BatchScriptPath" -WorkingDirectory "$ProjectRoot"

# Configure trigger based on frequency
switch ($Frequency) {
    "Daily" {
        $Trigger = New-ScheduledTaskTrigger -Daily -At $Time
        Write-Host "Schedule: Daily at $Time" -ForegroundColor Yellow
    }
    "Weekly" {
        $Trigger = New-ScheduledTaskTrigger -Weekly -DaysOfWeek $DayOfWeek -At $Time
        Write-Host "Schedule: Weekly on $DayOfWeek at $Time" -ForegroundColor Yellow
    }
    "OnDemand" {
        $Trigger = $null
        Write-Host "Schedule: Manual execution only (no automatic trigger)" -ForegroundColor Yellow
    }
    "Every5Minutes" {
        $Trigger = New-ScheduledTaskTrigger `
        -Once `
        -At (Get-Date).AddMinutes(1) `
        -RepetitionInterval (New-TimeSpan -Minutes 5) `
        -RepetitionDuration (New-TimeSpan -Days 3650)

    Write-Host "Schedule: Every 5 minutes" -ForegroundColor Yellow
}
}

# Task settings
$Settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -StartWhenAvailable `
    -RunOnlyIfNetworkAvailable `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2) `
    -RestartCount 3 `
    -RestartInterval (New-TimeSpan -Minutes 5) `
    -MultipleInstances IgnoreNew

# Task principal (run as current user)
$Principal = New-ScheduledTaskPrincipal -UserId "$env:USERDOMAIN\$env:USERNAME" -LogonType Interactive

Write-Host ""
Write-Host "Task Configuration:" -ForegroundColor Cyan
Write-Host "  Task Name: $TaskName" -ForegroundColor White
Write-Host "  User: $env:USERDOMAIN\$env:USERNAME" -ForegroundColor White
Write-Host "  Working Directory: $ProjectRoot" -ForegroundColor White
Write-Host "  Execution Timeout: 2 hours" -ForegroundColor White
Write-Host "  Auto Restart on Failure: Yes (3 attempts)" -ForegroundColor White
Write-Host ""

# Check if task already exists
$ExistingTask = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue

if ($ExistingTask) {
    Write-Host "[WARNING] Task '$TaskName' already exists" -ForegroundColor Yellow
    $Response = Read-Host "Do you want to replace it? (Y/N)"
    
    if ($Response -eq "Y" -or $Response -eq "y") {
        Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
        Write-Host "[OK] Removed existing task" -ForegroundColor Green
    } else {
        Write-Host "[CANCELLED] Task creation cancelled" -ForegroundColor Yellow
        exit 0
    }
}

# Register the scheduled task
try {
    if ($Trigger) {
        Register-ScheduledTask `
            -TaskName $TaskName `
            -Action $Action `
            -Trigger $Trigger `
            -Settings $Settings `
            -Principal $Principal `
            -Description "RH-BigData automated ETL pipeline execution" `
            -ErrorAction Stop | Out-Null
    } else {
        # OnDemand mode - no trigger
        Register-ScheduledTask `
            -TaskName $TaskName `
            -Action $Action `
            -Settings $Settings `
            -Principal $Principal `
            -Description "RH-BigData ETL pipeline (manual execution)" `
            -ErrorAction Stop | Out-Null
    }
    
    Write-Host ""
    Write-Host "========================================" -ForegroundColor Green
    Write-Host "[SUCCESS] Scheduled task created successfully!" -ForegroundColor Green
    Write-Host "========================================" -ForegroundColor Green
    Write-Host ""
    
    # Display task information
    Write-Host "Task Management Commands:" -ForegroundColor Cyan
    Write-Host "  View task:    Get-ScheduledTask -TaskName '$TaskName'" -ForegroundColor White
    Write-Host "  Run now:      Start-ScheduledTask -TaskName '$TaskName'" -ForegroundColor White
    Write-Host "  Disable:      Disable-ScheduledTask -TaskName '$TaskName'" -ForegroundColor White
    Write-Host "  Enable:       Enable-ScheduledTask -TaskName '$TaskName'" -ForegroundColor White
    Write-Host "  Remove:       Unregister-ScheduledTask -TaskName '$TaskName'" -ForegroundColor White
    Write-Host ""
    Write-Host "Logs Location:" -ForegroundColor Cyan
    Write-Host "  ETL logs:     $ProjectRoot\logs\" -ForegroundColor White
    Write-Host "  Task Scheduler logs: Event Viewer > Task Scheduler" -ForegroundColor White
    Write-Host ""
    
    # Test execution prompt
    Write-Host "========================================" -ForegroundColor Cyan
    $TestRun = Read-Host "Do you want to test the task now? (Y/N)"
    
    if ($TestRun -eq "Y" -or $TestRun -eq "y") {
        Write-Host ""
        Write-Host "Starting test execution..." -ForegroundColor Yellow
        Write-Host "(Check logs folder for execution results)" -ForegroundColor Yellow
        Start-ScheduledTask -TaskName $TaskName
        
        Start-Sleep -Seconds 2
        
        $TaskInfo = Get-ScheduledTaskInfo -TaskName $TaskName
        Write-Host ""
        Write-Host "Task Status:" -ForegroundColor Cyan
        Write-Host "  Last Run Time: $($TaskInfo.LastRunTime)" -ForegroundColor White
        Write-Host "  Last Result: $($TaskInfo.LastTaskResult)" -ForegroundColor White
        Write-Host "  Next Run Time: $($TaskInfo.NextRunTime)" -ForegroundColor White
    }
    
} catch {
    Write-Host ""
    Write-Host "[ERROR] Failed to create scheduled task" -ForegroundColor Red
    Write-Host "Error: $_" -ForegroundColor Red
    Write-Host ""
    Write-Host "Common issues:" -ForegroundColor Yellow
    Write-Host "  - You may need to run PowerShell as Administrator" -ForegroundColor White
    Write-Host "  - Check if Task Scheduler service is running" -ForegroundColor White
    exit 1
}

Write-Host ""
Write-Host "Setup completed!" -ForegroundColor Green
