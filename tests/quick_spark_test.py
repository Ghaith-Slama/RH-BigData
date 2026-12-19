"""
Quick Spark Streaming Test - Publish events and verify processing
"""

import sys
import os
import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from kafka import KafkaProducer
from pymongo import MongoClient
from dotenv import load_dotenv

load_dotenv()


def test_spark_streaming():
    """Publish 5 events and wait for Spark to process them"""
    
    # Configuration
    kafka_bootstrap = 'localhost:9092'
    kafka_topic = 'rh-events'
    
    mongo_host = 'localhost'
    mongo_port = 27017
    mongo_user = 'admin'
    mongo_password = os.getenv('MONGO_ROOT_PASSWORD', 'mongodb_rh_2026')
    mongo_database = 'rh_events'
    mongo_collection = 'processed_hr_events'
    
    test_session_id = f'spark_test_{int(time.time())}_{uuid.uuid4().hex[:6]}'
    
    print("=" * 80)
    print("SPARK STREAMING QUICK TEST")
    print("=" * 80)
    
    # Step 1: Connect to MongoDB
    print("\n[1/5] Connecting to MongoDB...")
    try:
        mongo_client = MongoClient(
            host=mongo_host,
            port=mongo_port,
            username=mongo_user,
            password=mongo_password,
            serverSelectionTimeoutMS=5000
        )
        mongo_client.admin.command('ping')
        
        db = mongo_client[mongo_database]
        collection = db[mongo_collection]
        
        initial_count = collection.count_documents({})
        print(f"✓ MongoDB connected - {initial_count} events currently in database")
    except Exception as e:
        print(f"✗ MongoDB connection failed: {e}")
        return False
    
    # Step 2: Connect to Kafka
    print("\n[2/5] Connecting to Kafka...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8') if k else None,
            acks='all'
        )
        print(f"✓ Kafka producer connected")
    except Exception as e:
        print(f"✗ Kafka connection failed: {e}")
        return False
    
    # Step 3: Publish 5 test events
    print(f"\n[3/5] Publishing 5 test events...")
    event_ids = []
    
    for i in range(5):
        event_id = str(uuid.uuid4())
        publish_time = datetime.now(timezone.utc)
        
        event = {
            'event_id': event_id,
            'event_type': 'SPARK_FIX_VERIFICATION',
            'event_timestamp': publish_time.isoformat(),
            'event_source': 'spark_fix_test',
            'employee_id': 20000 + i,
            'event_data': {
                'name': f'Spark Test Employee {i+1}',
                'department_id': 2000,
                'department_name': 'Spark Verification Department',
                'job_title': 'Test Engineer',
                'work_email': f'sparktest{i+1}@test.local',
                '_test_session': test_session_id,
                '_publish_time': publish_time.isoformat(),
                '_sequence': i + 1
            },
            'schema_version': '1.0.0'
        }
        
        future = producer.send(kafka_topic, key=event['employee_id'], value=event)
        record_metadata = future.get(timeout=10)
        
        event_ids.append(event_id)
        print(f"  Event {i+1}/5: {event_id[:8]}... → partition {record_metadata.partition}, offset {record_metadata.offset}")
    
    producer.flush()
    producer.close()
    print(f"✓ Published 5 events to Kafka")
    
    # Step 4: Wait for Spark to process (trigger interval is 10 seconds)
    print(f"\n[4/5] Waiting for Spark to process events (max 60 seconds)...")
    print("  Note: Spark trigger interval is 10 seconds")
    
    start_wait = time.time()
    found_count = 0
    max_wait = 60
    
    while found_count < len(event_ids) and (time.time() - start_wait) < max_wait:
        found_count = collection.count_documents({'event_id': {'$in': event_ids}})
        
        if found_count > 0:
            elapsed = time.time() - start_wait
            print(f"  Found {found_count}/5 events after {elapsed:.1f}s")
        
        if found_count < len(event_ids):
            time.sleep(2)
    
    total_wait = time.time() - start_wait
    
    # Step 5: Results
    print(f"\n[5/5] Results:")
    print(f"  Events published: 5")
    print(f"  Events processed: {found_count}")
    print(f"  Wait time: {total_wait:.1f}s")
    
    if found_count == 5:
        print("\n" + "=" * 80)
        print("✓✓✓ TEST PASSED ✓✓✓")
        print("Spark Structured Streaming is processing events successfully!")
        print("=" * 80)
        
        # Cleanup test events
        print("\nCleaning up test events...")
        delete_result = collection.delete_many({'event_source': 'spark_fix_test', 'event_data._test_session': test_session_id})
        print(f"✓ Deleted {delete_result.deleted_count} test events")
        
        mongo_client.close()
        return True
    else:
        print("\n" + "=" * 80)
        print(f"⚠⚠⚠ TEST PARTIAL ⚠⚠⚠")
        print(f"Only {found_count}/5 events processed after {total_wait:.1f}s")
        print("Spark may still be processing or experiencing delays")
        print("=" * 80)
        mongo_client.close()
        return False


if __name__ == "__main__":
    try:
        success = test_spark_streaming()
        sys.exit(0 if success else 1)
    except Exception as e:
        print(f"\n✗ Test error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
