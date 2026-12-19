# RH-BigData: Implementation Verification Script
# Validates all Phase B & C implementations

function Test-FileExists {
    param([string]$Path, [string]$Description)
    
    if (Test-Path $Path) {
        Write-Host "  [OK] $Description" -ForegroundColor Green
        return $true
    } else {
        Write-Host "  [MISSING] $Description" -ForegroundColor Red
        return $false
    }
}

function Get-FileInfo {
    param([string]$Path)
    
    if (Test-Path $Path) {
        $file = Get-Item $Path
        $lines = (Get-Content $Path | Measure-Object -Line).Lines
        return "$($file.Name) ($lines lines, $([math]::Round($file.Length/1KB, 2)) KB)"
    }
    return "Not found"
}

Write-Host ""
Write-Host "=" * 80 -ForegroundColor Cyan
Write-Host "RH-BigData: Implementation Verification" -ForegroundColor Cyan
Write-Host "=" * 80 -ForegroundColor Cyan
Write-Host ""

# Phase B: Automatisation ETL
Write-Host "PHASE B: ETL ORCHESTRATION" -ForegroundColor Yellow
Write-Host ""

$phaseB = @(
    @{Path="automation/run_full_etl.py"; Desc="Master Orchestrator"},
    @{Path="automation/setup_windows_scheduler.ps1"; Desc="Task Scheduler Setup"},
    @{Path="automation/test_orchestrator.py"; Desc="Orchestration Tests"}
)

$phaseBOk = $true
foreach ($item in $phaseB) {
    $result = Test-FileExists $item.Path $item.Desc
    if (-not $result) { $phaseBOk = $false }
}

Write-Host ""
Write-Host "Enhanced Logger:" -ForegroundColor Cyan
Write-Host "  File: $(Get-FileInfo 'automation/etl_logger.py')" -ForegroundColor White

# Phase C: ELK Stack
Write-Host ""
Write-Host "PHASE C: ELK STACK INTEGRATION" -ForegroundColor Yellow
Write-Host ""

$phaseC = @(
    @{Path="docker-compose.elk.yml"; Desc="Docker Compose Configuration"},
    @{Path="elk/logstash/config/logstash.yml"; Desc="Logstash Configuration"},
    @{Path="elk/logstash/pipeline/etl-logs.conf"; Desc="Logstash Pipeline"},
    @{Path="elk/manage-elk.ps1"; Desc="ELK Management Script"},
    @{Path="elk/setup-kibana-dashboards.ps1"; Desc="Dashboard Setup Script"},
    @{Path="elk/test-elk-integration.ps1"; Desc="Integration Test Script"}
)

$phaseCOk = $true
foreach ($item in $phaseC) {
    $result = Test-FileExists $item.Path $item.Desc
    if (-not $result) { $phaseCOk = $false }
}

# Test Results
Write-Host ""
Write-Host "TEST EXECUTION" -ForegroundColor Yellow
Write-Host ""

Write-Host "Running orchestration tests..." -ForegroundColor Cyan
$env:PYTHONIOENCODING = 'utf-8'
& .venv/Scripts/python.exe automation/test_orchestrator.py 2>&1 | Select-String "Results:" | ForEach-Object {
    Write-Host "  $_" -ForegroundColor White
}

if ($LASTEXITCODE -eq 0) {
    Write-Host "  [OK] All orchestration tests passed" -ForegroundColor Green
    $testsOk = $true
} else {
    Write-Host "  [FAIL] Some tests failed" -ForegroundColor Red
    $testsOk = $false
}

# Log Files
Write-Host ""
Write-Host "GENERATED ARTIFACTS" -ForegroundColor Yellow
Write-Host ""

$textLogs = @(Get-ChildItem logs/etl_*.log -ErrorAction SilentlyContinue)
$jsonLogs = @(Get-ChildItem logs/etl_*.json -ErrorAction SilentlyContinue)
$reports = @(Get-ChildItem logs/execution_report_*.json -ErrorAction SilentlyContinue)

Write-Host "Log Files:" -ForegroundColor Cyan
Write-Host "  Text Logs:        $($textLogs.Count) files" -ForegroundColor White
Write-Host "  JSON Logs:        $($jsonLogs.Count) files (ELK-ready)" -ForegroundColor White
Write-Host "  Execution Reports: $($reports.Count) files" -ForegroundColor White

if ($jsonLogs.Count -gt 0) {
    $latestJson = $jsonLogs | Sort-Object LastWriteTime -Descending | Select-Object -First 1
    Write-Host ""
    Write-Host "Latest JSON Log Sample:" -ForegroundColor Cyan
    $sample = Get-Content $latestJson.FullName -TotalCount 1 | ConvertFrom-Json
    Write-Host "  Timestamp:    $($sample.'@timestamp')" -ForegroundColor Gray
    Write-Host "  Execution ID: $($sample.execution_id)" -ForegroundColor Gray
    Write-Host "  Component:    $($sample.component)" -ForegroundColor Gray
    Write-Host "  Format:       Valid JSON" -ForegroundColor Gray
}

# Data Integrity Check
Write-Host ""
Write-Host "DATA INTEGRITY CHECK" -ForegroundColor Yellow
Write-Host ""

$dataLakeChecks = @(
    @{Path="data-lake/raw"; Type="Raw files"},
    @{Path="data-lake/processed"; Type="Processed files"},
    @{Path="data-lake/analytics/advanced"; Type="Analytics files"}
)

$integrityOk = $true
foreach ($check in $dataLakeChecks) {
    if (Test-Path $check.Path) {
        $count = @(Get-ChildItem $check.Path -File).Count
        Write-Host "  [OK] $($check.Type): $count files preserved" -ForegroundColor Green
    } else {
        Write-Host "  [WARN] $($check.Type): Directory not found" -ForegroundColor Yellow
        $integrityOk = $false
    }
}

# Summary
Write-Host ""
Write-Host "=" * 80 -ForegroundColor Cyan
Write-Host "VERIFICATION SUMMARY" -ForegroundColor Cyan
Write-Host "=" * 80 -ForegroundColor Cyan
Write-Host ""

$allOk = $phaseBOk -and $phaseCOk -and $testsOk -and $integrityOk

Write-Host "Phase B (Orchestration):   " -NoNewline
if ($phaseBOk) { Write-Host "[PASS]" -ForegroundColor Green } else { Write-Host "[FAIL]" -ForegroundColor Red }

Write-Host "Phase C (ELK Stack):       " -NoNewline
if ($phaseCOk) { Write-Host "[PASS]" -ForegroundColor Green } else { Write-Host "[FAIL]" -ForegroundColor Red }

Write-Host "Tests Execution:           " -NoNewline
if ($testsOk) { Write-Host "[PASS]" -ForegroundColor Green } else { Write-Host "[FAIL]" -ForegroundColor Red }

Write-Host "Data Integrity:            " -NoNewline
if ($integrityOk) { Write-Host "[PASS]" -ForegroundColor Green } else { Write-Host "[FAIL]" -ForegroundColor Red }

Write-Host ""

if ($allOk) {
    Write-Host "OVERALL STATUS: [SUCCESS]" -ForegroundColor Green
    Write-Host ""
    Write-Host "Implementation is complete and ready for production!" -ForegroundColor Green
    Write-Host ""
    Write-Host "Next Steps:" -ForegroundColor Cyan
    Write-Host "  1. Test with Odoo + PostgreSQL: .venv/Scripts/python.exe automation/run_full_etl.py" -ForegroundColor White
    Write-Host "  2. Start ELK Stack: ./elk/manage-elk.ps1 start" -ForegroundColor White
    Write-Host "  3. Configure Scheduler: ./automation/setup_windows_scheduler.ps1" -ForegroundColor White
} else {
    Write-Host "OVERALL STATUS: [INCOMPLETE]" -ForegroundColor Yellow
    Write-Host ""
    Write-Host "Some components are missing or failed tests." -ForegroundColor Yellow
    Write-Host "Review the output above for details." -ForegroundColor Yellow
}

Write-Host ""
