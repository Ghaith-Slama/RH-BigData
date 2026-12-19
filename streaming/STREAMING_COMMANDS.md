# RH-BigData Streaming Commands

## Quick Start

### 1. Check Infrastructure
```powershell
.\streaming\check_infrastructure.ps1
```
Verifies that Kafka, MongoDB, and Redis are running and accessible.

### 2. Start Consumer
```powershell
.\streaming\start_consumer.ps1
```
Starts the streaming consumer that reads from Kafka and writes to MongoDB + Redis.
Press `Ctrl+C` to stop.

### 3. Test Complete Flow
```powershell
.\streaming\test_complete_flow.ps1
```
Runs end-to-end test: Producer → Kafka → Consumer → MongoDB + Redis.

---

## Producer Commands

### Simulate Events (Testing)
```powershell
# Generate 5 test events
.\.venv\Scripts\python.exe streaming\odoo_kafka_producer.py simulate 5
```

### Poll Odoo (Production)
```powershell
# Single poll for real Odoo changes
.\.venv\Scripts\python.exe streaming\odoo_kafka_producer.py poll
```

### Continuous Polling
```powershell
# Poll every 60 seconds
.\.venv\Scripts\python.exe streaming\odoo_kafka_producer.py poll --interval 60
```

---

## Consumer Commands

### Start Consumer
```powershell
.\.venv\Scripts\python.exe streaming\kafka_to_mongodb_redis.py
```
Consumes events from Kafka and writes to MongoDB + Redis.

---

## Verification Commands

### Verify MongoDB & Redis
```powershell
.\.venv\Scripts\python.exe streaming\verify_mongodb_redis.py
```
Shows document counts, event types, and KPI values.

### Check Kafka Topic
```powershell
# View messages in topic (requires kafka-console-consumer)
docker exec -it rh-bigdata-kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic rh-events \
  --from-beginning \
  --max-messages 10
```

---

## Infrastructure Management

### Start Streaming Services
```powershell
docker compose -f docker-compose.streaming.yml up -d
```

### Stop Streaming Services
```powershell
docker compose -f docker-compose.streaming.yml stop
```

### View Logs
```powershell
# Kafka logs
docker logs rh-bigdata-kafka -f

# MongoDB logs
docker logs rh-bigdata-mongodb -f

# Redis logs
docker logs rh-bigdata-redis -f
```

### Restart Service
```powershell
docker compose -f docker-compose.streaming.yml restart kafka
docker compose -f docker-compose.streaming.yml restart mongodb
docker compose -f docker-compose.streaming.yml restart redis
```

---

## MongoDB Direct Access

### Connect to MongoDB
```powershell
docker exec -it rh-bigdata-mongodb mongosh -u admin -p mongodb_rh_2026
```

### Query Events
```javascript
use rh_events

// Count all events
db.processed_hr_events.countDocuments()

// Count by type
db.processed_hr_events.countDocuments({event_type: "EMPLOYEE_CREATED"})
db.processed_hr_events.countDocuments({event_type: "EMPLOYEE_UPDATED"})

// Count by source
db.processed_hr_events.countDocuments({event_source: "odoo"})
db.processed_hr_events.countDocuments({event_source: "odoo_simulator"})

// View recent events
db.processed_hr_events.find().sort({processing_timestamp: -1}).limit(5).pretty()

// Find specific employee events
db.processed_hr_events.find({employee_id: 28}).pretty()
```

---

## Redis Direct Access

### Connect to Redis
```powershell
docker exec -it rh-bigdata-redis redis-cli -a redis_rh_2026
```

### Check KPIs
```redis
# Realtime KPIs (production)
GET rh:kpi:realtime:events_processed
GET rh:kpi:realtime:employee_created
GET rh:kpi:realtime:employee_updated
GET rh:kpi:realtime:last_event_timestamp

# Simulation KPIs (testing)
GET rh:kpi:simulation:events_processed
GET rh:kpi:simulation:employee_created
GET rh:kpi:simulation:employee_updated

# List all RH keys
KEYS rh:*
```

---

## Troubleshooting

### Reset Consumer State (Reprocess All Events)
```powershell
# Stop consumer first, then:
docker exec -it rh-bigdata-kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group rh-bigdata-consumer-group \
  --reset-offsets \
  --to-earliest \
  --topic rh-events \
  --execute
```

### Clear MongoDB Events
```powershell
docker exec -it rh-bigdata-mongodb mongosh -u admin -p mongodb_rh_2026 \
  --eval "use rh_events; db.processed_hr_events.deleteMany({})"
```

### Reset Redis KPIs
```powershell
docker exec -it rh-bigdata-redis redis-cli -a redis_rh_2026 \
  FLUSHDB
```

### Reset Producer Watermark (Reprocess All Employees)
```powershell
Remove-Item streaming\state\odoo_watermark.json -ErrorAction SilentlyContinue
```

---

## Architecture

```
STREAMING PIPELINE:
Odoo Events → Kafka Topic (rh-events) → Python Consumer → MongoDB + Redis

BATCH PIPELINE (Preserved):
Odoo → Raw JSON → PySpark Batch → PostgreSQL → Elasticsearch → Kibana
```

---

## Notes

- **Batch pipeline**: Intact and operational (do not modify)
- **Simulation events**: Marked with `_is_simulation: true` and stored in separate Redis keys
- **Real events**: From Odoo via polling, stored in `rh:kpi:realtime:*` keys
- **Idempotence**: `event_id` unique index prevents duplicate processing
- **Consumer timeout**: 30 seconds (configurable in kafka_to_mongodb_redis.py)
