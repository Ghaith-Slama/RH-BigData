# RH-BigData: ELK Stack Integration Test
# Validates that logs are properly ingested into Elasticsearch

param(
    [Parameter(Mandatory=$false)]
    [switch]$GenerateTestLogs
)

$ElasticsearchUrl = "http://localhost:9200"
$KibanaUrl = "http://localhost:5601"

function Show-Header {
    param([string]$Title)
    Write-Host ""
    Write-Host "========================================" -ForegroundColor Cyan
    Write-Host $Title -ForegroundColor Cyan
    Write-Host "========================================" -ForegroundColor Cyan
    Write-Host ""
}

function Test-Service {
    param(
        [string]$Name,
        [string]$Url
    )
    
    try {
        $response = Invoke-WebRequest -Uri $Url -TimeoutSec 5 -ErrorAction Stop
        Write-Host "  [OK] $Name is running" -ForegroundColor Green
        return $true
    } catch {
        Write-Host "  [FAIL] $Name is not responding" -ForegroundColor Red
        return $false
    }
}

function Get-IndexStats {
    try {
        $response = Invoke-RestMethod -Uri "$ElasticsearchUrl/rh-bigdata-etl-*/_stats" -ErrorAction Stop
        
        $totalDocs = 0
        $totalSize = 0
        $indices = @()
        
        foreach ($index in $response.indices.PSObject.Properties) {
            $indexName = $index.Name
            $stats = $index.Value
            
            $docs = $stats.primaries.docs.count
            $size = $stats.primaries.store.size_in_bytes
            
            $totalDocs += $docs
            $totalSize += $size
            
            $indices += @{
                name = $indexName
                docs = $docs
                size = [math]::Round($size / 1KB, 2)
            }
        }
        
        return @{
            total_docs = $totalDocs
            total_size = [math]::Round($totalSize / 1KB, 2)
            indices = $indices
        }
    } catch {
        return $null
    }
}

function Search-RecentLogs {
    param([int]$Size = 10)
    
    $query = @{
        size = $Size
        sort = @(
            @{ "@timestamp" = @{ order = "desc" } }
        )
        query = @{
            match_all = @{}
        }
    } | ConvertTo-Json -Depth 10
    
    try {
        $response = Invoke-RestMethod `
            -Uri "$ElasticsearchUrl/rh-bigdata-etl-*/_search" `
            -Method Post `
            -ContentType "application/json" `
            -Body $query `
            -ErrorAction Stop
        
        return $response.hits.hits
    } catch {
        return $null
    }
}

function Generate-TestLogs {
    Write-Host "Generating test logs..." -ForegroundColor Yellow
    
    $env:PYTHONIOENCODING = 'utf-8'
    
    # Run test orchestrator to generate JSON logs
    & .venv/Scripts/python.exe automation/test_orchestrator.py
    
    if ($LASTEXITCODE -eq 0) {
        Write-Host "[OK] Test logs generated" -ForegroundColor Green
        Write-Host "Waiting 10 seconds for Logstash to process..." -ForegroundColor Yellow
        Start-Sleep -Seconds 10
        return $true
    } else {
        Write-Host "[ERROR] Failed to generate test logs" -ForegroundColor Red
        return $false
    }
}

# Main script
Show-Header "RH-BigData: ELK Integration Test"

Write-Host "Step 1: Service Health Checks" -ForegroundColor Cyan
Write-Host ""

$esOk = Test-Service "Elasticsearch" "$ElasticsearchUrl/_cluster/health"
$kbOk = Test-Service "Kibana" "$KibanaUrl/api/status"
$lsOk = Test-Service "Logstash" "http://localhost:9600/"

if (-not ($esOk -and $kbOk -and $lsOk)) {
    Write-Host ""
    Write-Host "[ERROR] One or more services are not running" -ForegroundColor Red
    Write-Host "Start ELK Stack: ./elk/manage-elk.ps1 start" -ForegroundColor Yellow
    exit 1
}

Write-Host ""
Write-Host "Step 2: Check Elasticsearch Indices" -ForegroundColor Cyan
Write-Host ""

$stats = Get-IndexStats

if ($stats) {
    Write-Host "  Total Documents: $($stats.total_docs)" -ForegroundColor White
    Write-Host "  Total Size: $($stats.total_size) KB" -ForegroundColor White
    Write-Host ""
    
    if ($stats.indices.Count -gt 0) {
        Write-Host "  Indices:" -ForegroundColor White
        foreach ($index in $stats.indices) {
            Write-Host "    - $($index.name): $($index.docs) docs ($($index.size) KB)" -ForegroundColor Gray
        }
    } else {
        Write-Host "  [INFO] No indices found yet" -ForegroundColor Yellow
    }
} else {
    Write-Host "  [INFO] No indices found" -ForegroundColor Yellow
}

# Generate test logs if requested
if ($GenerateTestLogs) {
    Write-Host ""
    Write-Host "Step 3: Generate Test Logs" -ForegroundColor Cyan
    Write-Host ""
    
    if (-not (Generate-TestLogs)) {
        exit 1
    }
    
    # Refresh stats
    $stats = Get-IndexStats
}

Write-Host ""
Write-Host "Step 4: Search Recent Logs" -ForegroundColor Cyan
Write-Host ""

$recentLogs = Search-RecentLogs -Size 5

if ($recentLogs -and $recentLogs.Count -gt 0) {
    Write-Host "  [OK] Found $($recentLogs.Count) recent log entries" -ForegroundColor Green
    Write-Host ""
    Write-Host "  Recent Logs:" -ForegroundColor White
    
    foreach ($log in $recentLogs) {
        $source = $log._source
        $timestamp = $source.'@timestamp'
        $level = $source.log_level
        $component = $source.component
        $message = $source.message
        
        $levelColor = switch ($level) {
            "ERROR" { "Red" }
            "WARNING" { "Yellow" }
            default { "White" }
        }
        
        Write-Host "    [$timestamp] [$level] $component" -ForegroundColor $levelColor
        Write-Host "      $($message.Substring(0, [Math]::Min(80, $message.Length)))..." -ForegroundColor Gray
        Write-Host ""
    }
    
    Write-Host "[SUCCESS] ELK integration is working!" -ForegroundColor Green
} else {
    Write-Host "  [WARNING] No logs found in Elasticsearch" -ForegroundColor Yellow
    Write-Host ""
    Write-Host "  Possible reasons:" -ForegroundColor Yellow
    Write-Host "    1. No ETL executions have run yet" -ForegroundColor Gray
    Write-Host "    2. Logstash is still processing logs" -ForegroundColor Gray
    Write-Host "    3. JSON log files don't exist in logs/ directory" -ForegroundColor Gray
    Write-Host ""
    Write-Host "  Try:" -ForegroundColor Cyan
    Write-Host "    ./elk/test-elk-integration.ps1 -GenerateTestLogs" -ForegroundColor White
}

Write-Host ""
Write-Host "Step 5: Verification Summary" -ForegroundColor Cyan
Write-Host ""

$allOk = $esOk -and $kbOk -and $lsOk -and ($recentLogs -and $recentLogs.Count -gt 0)

if ($allOk) {
    Write-Host "[SUCCESS] All checks passed!" -ForegroundColor Green
    Write-Host ""
    Write-Host "Next steps:" -ForegroundColor Cyan
    Write-Host "  1. Open Kibana: $KibanaUrl" -ForegroundColor White
    Write-Host "  2. Setup dashboards: ./elk/setup-kibana-dashboards.ps1" -ForegroundColor White
    Write-Host "  3. Run ETL pipeline: .venv/Scripts/python.exe automation/run_full_etl.py" -ForegroundColor White
} else {
    Write-Host "[WARNING] Some checks failed" -ForegroundColor Yellow
    Write-Host "Review the output above for details" -ForegroundColor Yellow
}

Write-Host ""
