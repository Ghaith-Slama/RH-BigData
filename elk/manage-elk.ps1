# RH-BigData: ELK Stack Management Script
# Start, stop, and manage Elasticsearch, Logstash, and Kibana

param(
    [Parameter(Mandatory=$true)]
    [ValidateSet("start", "stop", "restart", "status", "logs", "clean")]
    [string]$Action
)

$ComposeFile = "docker-compose.elk.yml"

function Show-Header {
    param([string]$Title)
    Write-Host ""
    Write-Host "========================================" -ForegroundColor Cyan
    Write-Host $Title -ForegroundColor Cyan
    Write-Host "========================================" -ForegroundColor Cyan
    Write-Host ""
}

function Test-DockerRunning {
    try {
        $null = docker info 2>&1
        return $true
    } catch {
        Write-Host "[ERROR] Docker is not running" -ForegroundColor Red
        Write-Host "Please start Docker Desktop and try again" -ForegroundColor Yellow
        return $false
    }
}

function Wait-ForElasticsearch {
    Write-Host "Waiting for Elasticsearch to be ready..." -ForegroundColor Yellow
    
    $maxAttempts = 30
    $attempt = 0
    
    while ($attempt -lt $maxAttempts) {
        try {
            $response = Invoke-WebRequest -Uri "http://localhost:9200/_cluster/health" -TimeoutSec 2 -ErrorAction SilentlyContinue
            if ($response.StatusCode -eq 200) {
                Write-Host "[OK] Elasticsearch is ready" -ForegroundColor Green
                return $true
            }
        } catch {
            # Continue waiting
        }
        
        $attempt++
        Write-Host "  Attempt $attempt/$maxAttempts..." -ForegroundColor Gray
        Start-Sleep -Seconds 2
    }
    
    Write-Host "[WARNING] Elasticsearch may not be fully ready" -ForegroundColor Yellow
    return $false
}

function Wait-ForKibana {
    Write-Host "Waiting for Kibana to be ready..." -ForegroundColor Yellow
    
    $maxAttempts = 30
    $attempt = 0
    
    while ($attempt -lt $maxAttempts) {
        try {
            $response = Invoke-WebRequest -Uri "http://localhost:5601/api/status" -TimeoutSec 2 -ErrorAction SilentlyContinue
            if ($response.StatusCode -eq 200) {
                Write-Host "[OK] Kibana is ready" -ForegroundColor Green
                return $true
            }
        } catch {
            # Continue waiting
        }
        
        $attempt++
        Write-Host "  Attempt $attempt/$maxAttempts..." -ForegroundColor Gray
        Start-Sleep -Seconds 2
    }
    
    Write-Host "[WARNING] Kibana may not be fully ready" -ForegroundColor Yellow
    return $false
}

# Main script
Show-Header "RH-BigData: ELK Stack Manager"

# Check Docker
if (-not (Test-DockerRunning)) {
    exit 1
}

switch ($Action) {
    "start" {
        Write-Host "Starting ELK Stack..." -ForegroundColor Green
        Write-Host ""
        
        docker-compose -f $ComposeFile up -d
        
        if ($LASTEXITCODE -eq 0) {
            Write-Host ""
            Write-Host "[OK] ELK Stack started successfully" -ForegroundColor Green
            Write-Host ""
            
            # Wait for services
            Wait-ForElasticsearch
            Wait-ForKibana
            
            Write-Host ""
            Write-Host "Service URLs:" -ForegroundColor Cyan
            Write-Host "  Elasticsearch: http://localhost:9200" -ForegroundColor White
            Write-Host "  Kibana:        http://localhost:5601" -ForegroundColor White
            Write-Host "  Logstash API:  http://localhost:9600" -ForegroundColor White
            Write-Host ""
            Write-Host "Quick Commands:" -ForegroundColor Cyan
            Write-Host "  View logs:    ./elk/manage-elk.ps1 logs" -ForegroundColor White
            Write-Host "  Check status: ./elk/manage-elk.ps1 status" -ForegroundColor White
            Write-Host "  Stop stack:   ./elk/manage-elk.ps1 stop" -ForegroundColor White
        } else {
            Write-Host "[ERROR] Failed to start ELK Stack" -ForegroundColor Red
            exit 1
        }
    }
    
    "stop" {
        Write-Host "Stopping ELK Stack..." -ForegroundColor Yellow
        Write-Host ""
        
        docker-compose -f $ComposeFile stop
        
        if ($LASTEXITCODE -eq 0) {
            Write-Host ""
            Write-Host "[OK] ELK Stack stopped" -ForegroundColor Green
        } else {
            Write-Host "[ERROR] Failed to stop ELK Stack" -ForegroundColor Red
            exit 1
        }
    }
    
    "restart" {
        Write-Host "Restarting ELK Stack..." -ForegroundColor Yellow
        Write-Host ""
        
        docker-compose -f $ComposeFile restart
        
        if ($LASTEXITCODE -eq 0) {
            Write-Host ""
            Write-Host "[OK] ELK Stack restarted" -ForegroundColor Green
            
            Wait-ForElasticsearch
            Wait-ForKibana
        } else {
            Write-Host "[ERROR] Failed to restart ELK Stack" -ForegroundColor Red
            exit 1
        }
    }
    
    "status" {
        Write-Host "ELK Stack Status:" -ForegroundColor Cyan
        Write-Host ""
        
        docker-compose -f $ComposeFile ps
        
        Write-Host ""
        Write-Host "Service Health Checks:" -ForegroundColor Cyan
        
        # Check Elasticsearch
        try {
            $esResponse = Invoke-RestMethod -Uri "http://localhost:9200/_cluster/health" -TimeoutSec 2
            Write-Host "  [OK] Elasticsearch: $($esResponse.status) - $($esResponse.number_of_nodes) node(s)" -ForegroundColor Green
        } catch {
            Write-Host "  [FAIL] Elasticsearch: Not responding" -ForegroundColor Red
        }
        
        # Check Kibana
        try {
            $kbResponse = Invoke-WebRequest -Uri "http://localhost:5601/api/status" -TimeoutSec 2
            if ($kbResponse.StatusCode -eq 200) {
                Write-Host "  [OK] Kibana: Running" -ForegroundColor Green
            }
        } catch {
            Write-Host "  [FAIL] Kibana: Not responding" -ForegroundColor Red
        }
        
        # Check Logstash
        try {
            $lsResponse = Invoke-RestMethod -Uri "http://localhost:9600/" -TimeoutSec 2
            Write-Host "  [OK] Logstash: $($lsResponse.version)" -ForegroundColor Green
        } catch {
            Write-Host "  [FAIL] Logstash: Not responding" -ForegroundColor Red
        }
        
        Write-Host ""
    }
    
    "logs" {
        Write-Host "ELK Stack Logs (Ctrl+C to exit):" -ForegroundColor Cyan
        Write-Host ""
        
        docker-compose -f $ComposeFile logs -f --tail=100
    }
    
    "clean" {
        Write-Host "[WARNING] This will remove all ELK containers and volumes" -ForegroundColor Yellow
        Write-Host "Data in Elasticsearch will be DELETED" -ForegroundColor Red
        Write-Host ""
        $confirm = Read-Host "Are you sure? (yes/no)"
        
        if ($confirm -eq "yes") {
            Write-Host ""
            Write-Host "Stopping and removing ELK Stack..." -ForegroundColor Yellow
            
            docker-compose -f $ComposeFile down -v
            
            Write-Host ""
            Write-Host "[OK] ELK Stack cleaned" -ForegroundColor Green
        } else {
            Write-Host "Operation cancelled" -ForegroundColor Yellow
        }
    }
}

Write-Host ""
