# RH-BigData: Start Streaming Consumer
# Starts the Kafka → MongoDB + Redis consumer

$ErrorActionPreference = "Stop"

Write-Host "=================================" -ForegroundColor Cyan
Write-Host "RH-BIGDATA STREAMING CONSUMER" -ForegroundColor Cyan
Write-Host "=================================" -ForegroundColor Cyan
Write-Host ""

# Check if virtual environment exists
if (-not (Test-Path ".venv\Scripts\python.exe")) {
    Write-Host "ERROR: Virtual environment not found" -ForegroundColor Red
    Write-Host "Please run: python -m venv .venv" -ForegroundColor Yellow
    exit 1
}

# Check Docker containers
Write-Host "[1/3] Checking streaming infrastructure..." -ForegroundColor Yellow
$containers = docker ps --filter "name=rh-bigdata-kafka" --filter "name=rh-bigdata-mongodb" --filter "name=rh-bigdata-redis" --format "{{.Names}}" | Measure-Object -Line

if ($containers.Lines -lt 3) {
    Write-Host "ERROR: Streaming containers not running" -ForegroundColor Red
    Write-Host "Please run: docker compose -f docker-compose.streaming.yml up -d" -ForegroundColor Yellow
    exit 1
}

Write-Host "✓ Kafka, MongoDB, and Redis are running" -ForegroundColor Green

# Start consumer
Write-Host ""
Write-Host "[2/3] Starting streaming consumer..." -ForegroundColor Yellow
Write-Host "Output: Kafka → MongoDB (rh_events.processed_hr_events) + Redis KPIs" -ForegroundColor Cyan
Write-Host ""
Write-Host "Press Ctrl+C to stop the consumer" -ForegroundColor Yellow
Write-Host ""

try {
    .\.venv\Scripts\python.exe streaming\kafka_to_mongodb_redis.py
}
catch {
    Write-Host ""
    Write-Host "Consumer stopped" -ForegroundColor Yellow
    exit 0
}
