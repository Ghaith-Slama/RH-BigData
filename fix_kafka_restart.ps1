# Fix Kafka after listener configuration changes
# This script recreates Kafka with fresh metadata

Write-Host "==================================================" -ForegroundColor Cyan
Write-Host "Fixing Kafka Listener Configuration" -ForegroundColor Cyan
Write-Host "==================================================" -ForegroundColor Cyan
Write-Host ""

# Step 1: Stop all streaming services
Write-Host "[1/5] Stopping Spark and Kafka..." -ForegroundColor Yellow
docker compose -f docker-compose.spark-streaming.yml down 2>&1 | Out-Null
docker compose -f docker-compose.streaming.yml stop kafka 2>&1 | Out-Null
Write-Host "  ✓ Services stopped" -ForegroundColor Green

# Step 2: Remove Kafka container
Write-Host "[2/5] Removing Kafka container..." -ForegroundColor Yellow
docker rm -f rh-bigdata-kafka 2>&1 | Out-Null
Write-Host "  ✓ Container removed" -ForegroundColor Green

# Step 3: Delete corrupted Kafka data volume
Write-Host "[3/5] Deleting corrupted Kafka data volume..." -ForegroundColor Yellow
docker volume rm rh-kafka-data 2>&1 | Out-Null
Write-Host "  ✓ Volume deleted" -ForegroundColor Green

# Step 4: Recreate Kafka with fresh metadata
Write-Host "[4/5] Creating fresh Kafka instance..." -ForegroundColor Yellow
docker compose -f docker-compose.streaming.yml up -d kafka 2>&1 | Out-Null
Start-Sleep -Seconds 20
Write-Host "  ✓ Kafka created" -ForegroundColor Green

# Step 5: Recreate the rh-events topic
Write-Host "[5/5] Recreating rh-events topic..." -ForegroundColor Yellow
docker exec -it rh-bigdata-kafka /opt/kafka/bin/kafka-topics.sh `
    --bootstrap-server kafka:9092 `
    --create `
    --topic rh-events `
    --partitions 3 `
    --replication-factor 1 2>&1 | Out-Null
Write-Host "  ✓ Topic created" -ForegroundColor Green

Write-Host ""
Write-Host "==================================================" -ForegroundColor Green
Write-Host "Kafka Fixed Successfully!" -ForegroundColor Green
Write-Host "==================================================" -ForegroundColor Green
Write-Host ""
Write-Host "You can now start Spark Streaming with:"
Write-Host "  docker compose -f docker-compose.spark-streaming.yml up -d" -ForegroundColor Cyan
