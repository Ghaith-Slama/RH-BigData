"""
RH-BigData: Kafka Consumer → MongoDB + Redis (Proof of Concept)
Alternative implementation without Spark Structured Streaming (Windows compatibility issue)
"""

import sys
import os
import json
from pathlib import Path
from datetime import datetime
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).parent.parent))
from automation.etl_logger import get_etl_logger

load_dotenv()
logger = get_etl_logger('kafka_mongodb_redis_consumer')

try:
    from kafka import KafkaConsumer
    from pymongo import MongoClient, errors as mongo_errors
    import redis
except ImportError:
    logger.error("Required packages not installed")
    sys.exit(1)

logger.info("=" * 80)
logger.info("KAFKA → MONGODB + REDIS CONSUMER (Proof of Concept)")
logger.info("=" * 80)

# Configuration
KAFKA_BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC_RH_EVENTS', 'rh-events')
MONGO_HOST = os.getenv('MONGO_HOST', 'localhost')
MONGO_PORT = int(os.getenv('MONGO_PORT', 27017))
MONGO_USER = os.getenv('MONGO_ROOT_USER', 'admin')
MONGO_PASSWORD = os.getenv('MONGO_ROOT_PASSWORD', 'mongodb_rh_2026')
MONGO_DATABASE = os.getenv('MONGO_DATABASE', 'rh_events')
MONGO_COLLECTION = 'processed_hr_events'
REDIS_HOST = os.getenv('REDIS_HOST', 'localhost')
REDIS_PORT = int(os.getenv('REDIS_PORT', 6379))
REDIS_PASSWORD = os.getenv('REDIS_PASSWORD', 'redis_rh_2026')
REDIS_DB = int(os.getenv('REDIS_DB', 0))

# Connect MongoDB
logger.info(f"Connecting to MongoDB: {MONGO_HOST}:{MONGO_PORT}")
mongo_client = MongoClient(
    host=MONGO_HOST, port=MONGO_PORT,
    username=MONGO_USER, password=MONGO_PASSWORD,
    serverSelectionTimeoutMS=5000
)
mongo_client.admin.command('ping')
db = mongo_client[MONGO_DATABASE]
collection = db[MONGO_COLLECTION]
collection.create_index("event_id", unique=True)
logger.info("✓ MongoDB connected")

# Connect Redis
logger.info(f"Connecting to Redis: {REDIS_HOST}:{REDIS_PORT}")
redis_client = redis.Redis(
    host=REDIS_HOST, port=REDIS_PORT,
    password=REDIS_PASSWORD, db=REDIS_DB,
    decode_responses=True, socket_timeout=5
)
redis_client.ping()
logger.info("✓ Redis connected")

# Connect Kafka
logger.info(f"Connecting to Kafka: {KAFKA_BOOTSTRAP}")
logger.info(f"Topic: {KAFKA_TOPIC}")

consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP,
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='rh-bigdata-consumer-group',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    consumer_timeout_ms=30000,
    client_id='rh-bigdata-consumer'
)

logger.info("✓ Kafka consumer connected")
logger.info("=" * 80)
logger.info("CONSUMING EVENTS (Ctrl+C to stop)...")
logger.info("=" * 80)

events_processed = 0
mongodb_inserts = 0
mongodb_updates = 0
mongodb_skipped = 0

try:
    for message in consumer:
        event = message.value
        events_processed += 1
        
        # Add processing metadata
        event['processing_timestamp'] = datetime.utcnow().isoformat()
        event['processing_status'] = 'SUCCESS'
        event['kafka_partition'] = message.partition
        event['kafka_offset'] = message.offset
        
        # Write to MongoDB (idempotent)
        try:
            result = collection.update_one(
                {'event_id': event['event_id']},
                {'$set': event},
                upsert=True
            )
            
            if result.upserted_id:
                mongodb_inserts += 1
                logger.info(f"[MongoDB] ✓ Inserted event {event['event_id']}")
            elif result.modified_count > 0:
                mongodb_updates += 1
                logger.info(f"[MongoDB] ✓ Updated event {event['event_id']}")
            else:
                mongodb_skipped += 1
                logger.info(f"[MongoDB] ⚠ Skipped duplicate {event['event_id']}")
        
        except mongo_errors.DuplicateKeyError:
            mongodb_skipped += 1
            logger.info(f"[MongoDB] ⚠ Duplicate event_id: {event['event_id']}")
        
        # Update Redis KPIs
        event_type = event.get('event_type')
        is_simulation = event.get('event_data', {}).get('_is_simulation', False)
        
        if is_simulation:
            redis_client.incr('rh:kpi:simulation:events_processed')
            if event_type == 'EMPLOYEE_CREATED':
                redis_client.incr('rh:kpi:simulation:employee_created')
            elif event_type == 'EMPLOYEE_UPDATED':
                redis_client.incr('rh:kpi:simulation:employee_updated')
            logger.info(f"[Redis] ✓ Updated simulation KPIs ({event_type})")
        else:
            redis_client.incr('rh:kpi:realtime:events_processed')
            if event_type == 'EMPLOYEE_CREATED':
                redis_client.incr('rh:kpi:realtime:employee_created')
            elif event_type == 'EMPLOYEE_UPDATED':
                redis_client.incr('rh:kpi:realtime:employee_updated')
            redis_client.set('rh:kpi:realtime:last_event_timestamp', 
                           event.get('event_timestamp', ''))
            logger.info(f"[Redis] ✓ Updated realtime KPIs ({event_type})")
        
        logger.info("-" * 80)

except KeyboardInterrupt:
    logger.info("\n\nStopping consumer...")

finally:
    consumer.close()
    mongo_client.close()
    redis_client.close()
    
    logger.info("=" * 80)
    logger.info("CONSUMER SUMMARY")
    logger.info("=" * 80)
    logger.info(f"Total events processed: {events_processed}")
    logger.info(f"MongoDB inserts: {mongodb_inserts}")
    logger.info(f"MongoDB updates: {mongodb_updates}")
    logger.info(f"MongoDB skipped: {mongodb_skipped}")
    logger.info("=" * 80)
    logger.info("✓ Consumer stopped cleanly")
