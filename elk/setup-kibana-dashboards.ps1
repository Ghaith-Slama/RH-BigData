# RH-BigData: Kibana Dashboard Setup Script
# Creates Data Views and Dashboards for ETL monitoring

$KibanaUrl = "http://localhost:5601"
$IndexPattern = "rh-bigdata-etl-*"

function Show-Header {
    param([string]$Title)
    Write-Host ""
    Write-Host "========================================" -ForegroundColor Cyan
    Write-Host $Title -ForegroundColor Cyan
    Write-Host "========================================" -ForegroundColor Cyan
    Write-Host ""
}

function Test-KibanaReady {
    try {
        $response = Invoke-WebRequest -Uri "$KibanaUrl/api/status" -TimeoutSec 5 -ErrorAction Stop
        return $response.StatusCode -eq 200
    } catch {
        return $false
    }
}

function Wait-ForKibana {
    Write-Host "Checking Kibana availability..." -ForegroundColor Yellow
    
    $maxAttempts = 10
    $attempt = 0
    
    while ($attempt -lt $maxAttempts) {
        if (Test-KibanaReady) {
            Write-Host "[OK] Kibana is ready" -ForegroundColor Green
            return $true
        }
        
        $attempt++
        Write-Host "  Waiting... ($attempt/$maxAttempts)" -ForegroundColor Gray
        Start-Sleep -Seconds 3
    }
    
    Write-Host "[ERROR] Kibana is not responding" -ForegroundColor Red
    return $false
}

function Create-DataView {
    Write-Host "Creating Data View: $IndexPattern" -ForegroundColor Yellow
    
    $body = @{
        data_view = @{
            title = $IndexPattern
            name = "RH-BigData ETL Logs"
            timeFieldName = "@timestamp"
        }
    } | ConvertTo-Json -Depth 10
    
    try {
        $headers = @{
            "Content-Type" = "application/json"
            "kbn-xsrf" = "true"
        }
        
        $response = Invoke-RestMethod `
            -Uri "$KibanaUrl/api/data_views/data_view" `
            -Method Post `
            -Headers $headers `
            -Body $body `
            -ErrorAction Stop
        
        Write-Host "[OK] Data View created: $($response.data_view.id)" -ForegroundColor Green
        return $response.data_view.id
    } catch {
        if ($_.Exception.Response.StatusCode -eq 409) {
            Write-Host "[INFO] Data View already exists" -ForegroundColor Yellow
            
            # Get existing data view
            try {
                $existing = Invoke-RestMethod -Uri "$KibanaUrl/api/data_views" -Headers $headers
                $dataView = $existing.data_view | Where-Object { $_.title -eq $IndexPattern } | Select-Object -First 1
                
                if ($dataView) {
                    Write-Host "[OK] Using existing Data View: $($dataView.id)" -ForegroundColor Green
                    return $dataView.id
                }
            } catch {
                Write-Host "[WARNING] Could not retrieve existing Data View" -ForegroundColor Yellow
            }
        } else {
            Write-Host "[ERROR] Failed to create Data View: $($_.Exception.Message)" -ForegroundColor Red
        }
        return $null
    }
}

function Show-Instructions {
    Write-Host ""
    Write-Host "========================================" -ForegroundColor Green
    Write-Host "Kibana Dashboard Setup Instructions" -ForegroundColor Green
    Write-Host "========================================" -ForegroundColor Green
    Write-Host ""
    
    Write-Host "Data View Created: $IndexPattern" -ForegroundColor Cyan
    Write-Host ""
    
    Write-Host "Next Steps:" -ForegroundColor Cyan
    Write-Host ""
    Write-Host "1. Open Kibana: http://localhost:5601" -ForegroundColor White
    Write-Host ""
    Write-Host "2. Navigate to: Analytics > Discover" -ForegroundColor White
    Write-Host "   - Select 'RH-BigData ETL Logs' data view" -ForegroundColor Gray
    Write-Host "   - Verify log entries are visible" -ForegroundColor Gray
    Write-Host ""
    Write-Host "3. Create Dashboard 1: ETL Pipeline Monitoring" -ForegroundColor White
    Write-Host "   - Navigate to: Analytics > Dashboard > Create dashboard" -ForegroundColor Gray
    Write-Host "   - Add visualizations:" -ForegroundColor Gray
    Write-Host "     * Metric: Total executions (count of execution_id)" -ForegroundColor Gray
    Write-Host "     * Gauge: Success rate (filter log_level != ERROR)" -ForegroundColor Gray
    Write-Host "     * Line chart: Executions over time" -ForegroundColor Gray
    Write-Host "     * Bar chart: Records processed by stage" -ForegroundColor Gray
    Write-Host ""
    Write-Host "4. Create Dashboard 2: PySpark Performance" -ForegroundColor White
    Write-Host "   - Add visualizations:" -ForegroundColor Gray
    Write-Host "     * Metric: Average duration" -ForegroundColor Gray
    Write-Host "     * Heatmap: Stage duration over time" -ForegroundColor Gray
    Write-Host "     * Line chart: Processing throughput" -ForegroundColor Gray
    Write-Host ""
    Write-Host "5. Create Dashboard 3: Error Monitoring" -ForegroundColor White
    Write-Host "   - Add visualizations:" -ForegroundColor Gray
    Write-Host "     * Metric: Error count (filter log_level = ERROR)" -ForegroundColor Gray
    Write-Host "     * Pie chart: Errors by component" -ForegroundColor Gray
    Write-Host "     * Data table: Recent errors" -ForegroundColor Gray
    Write-Host ""
    
    Write-Host "Useful KQL Queries:" -ForegroundColor Cyan
    Write-Host "  All errors:        log_level: ERROR" -ForegroundColor Gray
    Write-Host "  Specific stage:    stage: extraction" -ForegroundColor Gray
    Write-Host "  Execution ID:      execution_id: etl_20261214_*" -ForegroundColor Gray
    Write-Host "  Component:         component: *orchestrator*" -ForegroundColor Gray
    Write-Host ""
    
    Write-Host "Dashboard Export:" -ForegroundColor Cyan
    Write-Host "  After creating dashboards, export them via:" -ForegroundColor White
    Write-Host "  Stack Management > Saved Objects > Export" -ForegroundColor Gray
    Write-Host "  Save to: elk/kibana-dashboards.ndjson" -ForegroundColor Gray
    Write-Host ""
}

# Main script
Show-Header "RH-BigData: Kibana Dashboard Setup"

# Check Kibana
if (-not (Wait-ForKibana)) {
    Write-Host ""
    Write-Host "Please ensure Kibana is running:" -ForegroundColor Yellow
    Write-Host "  ./elk/manage-elk.ps1 start" -ForegroundColor White
    exit 1
}

# Create Data View
$dataViewId = Create-DataView

if ($dataViewId) {
    Show-Instructions
    
    Write-Host ""
    Write-Host "[SUCCESS] Setup completed!" -ForegroundColor Green
    Write-Host "Open Kibana: $KibanaUrl" -ForegroundColor Cyan
    Write-Host ""
} else {
    Write-Host ""
    Write-Host "[ERROR] Failed to create Data View" -ForegroundColor Red
    Write-Host "You may need to create it manually in Kibana" -ForegroundColor Yellow
    exit 1
}
