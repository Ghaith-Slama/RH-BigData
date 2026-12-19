"""
Quick Kafka consumer to verify events in rh-events topic
"""

import sys
import json
import os
from pathlib import Path
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).parent.parent))
from automation.etl_logger import get_etl_logger

load_dotenv()

logger = get_etl_logger('test_kafka_consumer')

try:
    from kafka import KafkaConsumer
except ImportError:
    logger.error("kafka-python not installed")
    sys.exit(1)

logger.info("=" * 80)
logger.info("KAFKA CONSUMER TEST - Reading rh-events topic")
logger.info("=" * 80)

kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
topic = os.getenv('KAFKA_TOPIC_RH_EVENTS', 'rh-events')

logger.info(f"Connecting to Kafka: {kafka_bootstrap}")
logger.info(f"Topic: {topic}")
logger.info("-" * 80)

try:
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=kafka_bootstrap,
        auto_offset_reset='earliest',
        enable_auto_commit=False,
        consumer_timeout_ms=10000,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        key_deserializer=lambda k: k.decode('utf-8') if k else None,
        client_id='rh-bigdata-test-consumer'
    )
    
    logger.info("✓ Consumer connected\n")
    
    messages_read = 0
    
    for message in consumer:
        messages_read += 1
        
        event = message.value
        
        logger.info(f"[Message #{messages_read}]")
        logger.info(f"  Partition: {message.partition}")
        logger.info(f"  Offset: {message.offset}")
        logger.info(f"  Key: {message.key}")
        logger.info(f"  Event Type: {event.get('event_type')}")
        logger.info(f"  Employee ID: {event.get('employee_id')}")
        logger.info(f"  Employee Name: {event.get('event_data', {}).get('name')}")
        logger.info(f"  Event Source: {event.get('event_source')}")
        logger.info(f"  Timestamp: {event.get('event_timestamp')}")
        
        # Check if simulation
        if event.get('event_data', {}).get('_is_simulation'):
            logger.info(f"  ⚠ SIMULATION EVENT")
        
        logger.info("-" * 80)
    
    consumer.close()
    
    logger.info(f"\n✓ Total messages read: {messages_read}")
    logger.info("=" * 80)

except Exception as e:
    logger.error(f"Consumer error: {e}", exc_info=True)
    sys.exit(1)
