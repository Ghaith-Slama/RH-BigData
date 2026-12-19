# ============================================================
# RH-BigData: Spark Structured Streaming Management Commands
# ============================================================

Write-Host ""
Write-Host "==================================================" -ForegroundColor Cyan
Write-Host "Spark Structured Streaming - Management Commands" -ForegroundColor Cyan
Write-Host "==================================================" -ForegroundColor Cyan
Write-Host ""

# Start Spark Streaming
Write-Host "[1] Start Spark Streaming:" -ForegroundColor Yellow
Write-Host "    docker compose -f docker-compose.spark-streaming.yml up -d" -ForegroundColor White
Write-Host ""

# Check Status
Write-Host "[2] Check Spark Status:" -ForegroundColor Yellow
Write-Host "    docker ps --filter 'name=spark'" -ForegroundColor White
Write-Host ""

# View Logs (Real-time)
Write-Host "[3] View Spark Logs (follow):" -ForegroundColor Yellow
Write-Host "    docker logs -f rh-bigdata-spark-streaming" -ForegroundColor White
Write-Host ""

# View Recent Logs
Write-Host "[4] View Recent Logs:" -ForegroundColor Yellow
Write-Host "    docker logs rh-bigdata-spark-streaming --tail 100" -ForegroundColor White
Write-Host ""

# Stop Spark Streaming
Write-Host "[5] Stop Spark Streaming:" -ForegroundColor Yellow
Write-Host "    docker compose -f docker-compose.spark-streaming.yml down" -ForegroundColor White
Write-Host ""

# Restart Spark Streaming
Write-Host "[6] Restart Spark Streaming:" -ForegroundColor Yellow
Write-Host "    docker restart rh-bigdata-spark-streaming" -ForegroundColor White
Write-Host ""

# Produce Test Events
Write-Host "[7] Produce Test Events:" -ForegroundColor Yellow
Write-Host "    .venv\Scripts\Activate.ps1" -ForegroundColor White
Write-Host "    python streaming/odoo_kafka_producer.py simulate --count 5" -ForegroundColor White
Write-Host ""

# Check MongoDB Documents
Write-Host "[8] Check Processed Events in MongoDB:" -ForegroundColor Yellow
Write-Host "    docker exec rh-bigdata-mongodb mongosh 'mongodb://admin:mongodb_rh_2026@localhost:27017/rh_events?authSource=admin' --quiet --eval 'db.processed_hr_events.countDocuments({})'" -ForegroundColor White
Write-Host ""

# Check Redis KPIs
Write-Host "[9] Check Redis KPIs:" -ForegroundColor Yellow
Write-Host "    docker exec rh-bigdata-redis redis-cli -a redis_rh_2026 --no-auth-warning MGET 'rh:kpi:simulation:events_processed' 'rh:kpi:simulation:employee_created' 'rh:kpi:simulation:employee_updated'" -ForegroundColor White
Write-Host ""

# View Sample Events
Write-Host "[10] View Sample Processed Events:" -ForegroundColor Yellow
Write-Host "     docker exec rh-bigdata-mongodb mongosh 'mongodb://admin:mongodb_rh_2026@localhost:27017/rh_events?authSource=admin' --quiet --eval 'db.processed_hr_events.find({}, {event_id: 1, event_type: 1, employee_id: 1, employee_name: 1}).limit(5)'" -ForegroundColor White
Write-Host ""

# Check for Duplicates
Write-Host "[11] Check for Duplicate Events:" -ForegroundColor Yellow
Write-Host "     docker exec rh-bigdata-mongodb mongosh 'mongodb://admin:mongodb_rh_2026@localhost:27017/rh_events?authSource=admin' --quiet --eval 'db.processed_hr_events.aggregate([{`$group: {_id: \"`$event_id\", count: {`$sum: 1}}}, {`$match: {count: {`$gt: 1}}}])'" -ForegroundColor White
Write-Host ""

# Full Status Check
Write-Host "[12] Full System Status:" -ForegroundColor Yellow
Write-Host "     docker ps --filter 'name=rh-bigdata' --format 'table {{.Names}}\t{{.Status}}'" -ForegroundColor White
Write-Host ""

Write-Host "==================================================" -ForegroundColor Green
Write-Host "Kafka Configuration:" -ForegroundColor Green
Write-Host "  - Windows clients: localhost:9092" -ForegroundColor White
Write-Host "  - Docker containers: kafka:29092" -ForegroundColor White
Write-Host "  - Topic: rh-events (3 partitions)" -ForegroundColor White
Write-Host "==================================================" -ForegroundColor Green
Write-Host ""
