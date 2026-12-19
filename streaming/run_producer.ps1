# RH-BigData: Kafka Producer Management Script
# Quick commands to run the Odoo Kafka Producer

param(
    [Parameter(Mandatory=$true)]
    [ValidateSet('simulate', 'poll-once', 'poll-continuous')]
    [string]$Mode,
    
    [int]$Count = 3,
    [int]$Interval = 60
)

$ErrorActionPreference = "Stop"

# Navigate to project root
$scriptPath = Split-Path -Parent $MyInvocation.MyCommand.Path
$projectRoot = Split-Path -Parent $scriptPath
Set-Location $projectRoot

# Check if virtual environment exists
if (!(Test-Path ".venv\Scripts\python.exe")) {
    Write-Error "Virtual environment not found. Please run: python -m venv .venv"
    exit 1
}

Write-Host "RH-BigData: Kafka Producer" -ForegroundColor Cyan
Write-Host "=" * 80 -ForegroundColor Cyan

switch ($Mode) {
    'simulate' {
        Write-Host "Mode: SIMULATE - Generating $Count test events" -ForegroundColor Yellow
        Write-Host ""
        & .venv\Scripts\python.exe streaming/odoo_kafka_producer.py simulate --count $Count
    }
    
    'poll-once' {
        Write-Host "Mode: POLL ONCE - Checking for changes" -ForegroundColor Green
        Write-Host ""
        & .venv\Scripts\python.exe streaming/odoo_kafka_producer.py poll
    }
    
    'poll-continuous' {
        Write-Host "Mode: POLL CONTINUOUS - Checking every $Interval seconds" -ForegroundColor Magenta
        Write-Host "Press Ctrl+C to stop" -ForegroundColor Gray
        Write-Host ""
        & .venv\Scripts\python.exe streaming/odoo_kafka_producer.py poll --continuous --interval $Interval
    }
}

Write-Host ""
Write-Host "Exited with code: $LASTEXITCODE" -ForegroundColor Gray
exit $LASTEXITCODE
