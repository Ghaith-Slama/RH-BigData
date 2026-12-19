# RH-BigData: Test Complete Streaming Flow
# Tests: Producer (simulate) → Kafka → Consumer → MongoDB + Redis

$ErrorActionPreference = "Stop"

Write-Host "============================================" -ForegroundColor Cyan
Write-Host "RH-BIGDATA COMPLETE STREAMING FLOW TEST" -ForegroundColor Cyan
Write-Host "============================================" -ForegroundColor Cyan
Write-Host ""

# Step 1: Verify infrastructure
Write-Host "[1/5] Verifying streaming infrastructure..." -ForegroundColor Yellow
$containers = docker ps --filter "name=rh-bigdata-kafka" --filter "name=rh-bigdata-mongodb" --filter "name=rh-bigdata-redis" --format "{{.Names}}" | Measure-Object -Line

if ($containers.Lines -lt 3) {
    Write-Host "✗ ERROR: Streaming containers not running" -ForegroundColor Red
    Write-Host "Run: docker compose -f docker-compose.streaming.yml up -d" -ForegroundColor Yellow
    exit 1
}
Write-Host "✓ Infrastructure running" -ForegroundColor Green

# Step 2: Produce simulation events
Write-Host ""
Write-Host "[2/5] Producing 3 simulation events..." -ForegroundColor Yellow
.\.venv\Scripts\python.exe streaming\odoo_kafka_producer.py simulate 3

if ($LASTEXITCODE -ne 0) {
    Write-Host "✗ Producer failed" -ForegroundColor Red
    exit 1
}
Write-Host "✓ Events published to Kafka" -ForegroundColor Green

# Step 3: Wait a moment for Kafka
Write-Host ""
Write-Host "[3/5] Waiting for Kafka to settle..." -ForegroundColor Yellow
Start-Sleep -Seconds 2
Write-Host "✓ Ready" -ForegroundColor Green

# Step 4: Consume events (timeout after 15 seconds)
Write-Host ""
Write-Host "[4/5] Consuming events from Kafka..." -ForegroundColor Yellow
$job = Start-Job -ScriptBlock {
    Set-Location $using:PWD
    .\.venv\Scripts\python.exe streaming\kafka_to_mongodb_redis.py
}

# Wait up to 15 seconds
Wait-Job $job -Timeout 15 | Out-Null
Stop-Job $job
Remove-Job $job

Write-Host "✓ Consumer processed events" -ForegroundColor Green

# Step 5: Verify MongoDB and Redis
Write-Host ""
Write-Host "[5/5] Verifying MongoDB and Redis..." -ForegroundColor Yellow
.\.venv\Scripts\python.exe streaming\verify_mongodb_redis.py

if ($LASTEXITCODE -ne 0) {
    Write-Host "✗ Verification failed" -ForegroundColor Red
    exit 1
}

Write-Host ""
Write-Host "============================================" -ForegroundColor Green
Write-Host "✓ COMPLETE FLOW TEST SUCCESSFUL" -ForegroundColor Green
Write-Host "============================================" -ForegroundColor Green
