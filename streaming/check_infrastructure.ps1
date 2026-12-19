# RH-BigData: Check Streaming Infrastructure
# Verifies Kafka, MongoDB, and Redis status

$ErrorActionPreference = "Stop"

Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "STREAMING INFRASTRUCTURE STATUS" -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan
Write-Host ""

# Check Docker containers
Write-Host "[DOCKER CONTAINERS]" -ForegroundColor Yellow
docker ps --filter "name=rh-bigdata-kafka" --filter "name=rh-bigdata-mongodb" --filter "name=rh-bigdata-redis" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

Write-Host ""

# Check ports
Write-Host "[PORT AVAILABILITY]" -ForegroundColor Yellow

function Test-ServicePort {
    param([string]$HostName, [int]$PortNum, [string]$ServiceName)
    
    $portInfo = "$HostName`:$PortNum"
    
    try {
        $tcp = New-Object System.Net.Sockets.TcpClient
        $tcp.Connect($HostName, $PortNum)
        $tcp.Close()
        Write-Host "checkmark $ServiceName ($portInfo)" -ForegroundColor Green
        return $true
    }
    catch {
        Write-Host "X $ServiceName ($portInfo) - NOT ACCESSIBLE" -ForegroundColor Red
        return $false
    }
}

$kafkaOk = Test-ServicePort -HostName "localhost" -PortNum 9092 -ServiceName "Kafka"
$mongoOk = Test-ServicePort -HostName "localhost" -PortNum 27017 -ServiceName "MongoDB"
$redisOk = Test-ServicePort -HostName "localhost" -PortNum 6379 -ServiceName "Redis"

Write-Host ""

# Overall status
if ($kafkaOk -and $mongoOk -and $redisOk) {
    Write-Host "==========================================" -ForegroundColor Green
    Write-Host "checkmark ALL SERVICES OPERATIONAL" -ForegroundColor Green
    Write-Host "==========================================" -ForegroundColor Green
    exit 0
}
else {
    Write-Host "==========================================" -ForegroundColor Red
    Write-Host "X SOME SERVICES NOT AVAILABLE" -ForegroundColor Red
    Write-Host "==========================================" -ForegroundColor Red
    Write-Host ""
    Write-Host "To start services:" -ForegroundColor Yellow
    Write-Host "docker compose -f docker-compose.streaming.yml up -d" -ForegroundColor Cyan
    exit 1
}
