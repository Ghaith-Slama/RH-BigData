"""
RH-BigData: Streaming Infrastructure Connectivity Tests
Tests Kafka, MongoDB, and Redis connections with real operations
"""

import sys
import os
import json
from pathlib import Path
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from automation.etl_logger import get_etl_logger

# Initialize logger
logger = get_etl_logger('test_streaming_infrastructure')

logger.info("=" * 80)
logger.info("RH-BIGDATA: STREAMING INFRASTRUCTURE CONNECTIVITY TESTS")
logger.info("=" * 80)

# Test results tracking
test_results = {
    'kafka': {'status': 'NOT_TESTED', 'details': {}},
    'mongodb': {'status': 'NOT_TESTED', 'details': {}},
    'redis': {'status': 'NOT_TESTED', 'details': {}}
}

# ===========================================================================
# TEST 1: KAFKA BROKER CONNECTIVITY & TOPIC OPERATIONS
# ===========================================================================
logger.info("\n[TEST 1] KAFKA BROKER CONNECTIVITY")
logger.info("-" * 80)

try:
    from kafka import KafkaProducer, KafkaConsumer, KafkaAdminClient
    from kafka.admin import NewTopic
    from kafka.errors import KafkaError
    
    kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    logger.info(f"Connecting to Kafka broker: {kafka_bootstrap}")
    
    # Test 1.1: Admin Client Connection
    logger.info("Testing admin client connection...")
    admin_client = KafkaAdminClient(
        bootstrap_servers=kafka_bootstrap,
        client_id='rh-bigdata-test-admin',
        request_timeout_ms=10000
    )
    
    # Get cluster metadata
    cluster_metadata = admin_client.list_topics()
    logger.info(f"✓ Connected to Kafka cluster")
    logger.info(f"  Existing topics: {list(cluster_metadata)}")
    test_results['kafka']['details']['cluster_connected'] = True
    test_results['kafka']['details']['existing_topics'] = list(cluster_metadata)
    
    # Test 1.2: Create Topic 'rh-events'
    logger.info("\nCreating topic 'rh-events'...")
    topic_name = 'rh-events'
    
    if topic_name in cluster_metadata:
        logger.info(f"  Topic '{topic_name}' already exists")
        test_results['kafka']['details']['topic_created'] = False
        test_results['kafka']['details']['topic_exists'] = True
    else:
        new_topic = NewTopic(
            name=topic_name,
            num_partitions=3,
            replication_factor=1
        )
        admin_client.create_topics([new_topic], validate_only=False)
        logger.info(f"✓ Topic '{topic_name}' created successfully")
        logger.info(f"  Partitions: 3, Replication Factor: 1")
        test_results['kafka']['details']['topic_created'] = True
        test_results['kafka']['details']['topic_exists'] = True
    
    # Test 1.3: Producer - Send Test Message
    logger.info("\nTesting Kafka Producer...")
    producer = KafkaProducer(
        bootstrap_servers=kafka_bootstrap,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        client_id='rh-bigdata-test-producer'
    )
    
    test_event = {
        'event_type': 'TEST_EVENT',
        'event_timestamp': datetime.utcnow().isoformat(),
        'event_data': {
            'test_id': 'connectivity_test_001',
            'message': 'This is a connectivity test from RH-BigData',
            'employee_id': 999,
            'action': 'TEST'
        }
    }
    
    future = producer.send(topic_name, value=test_event)
    record_metadata = future.get(timeout=10)
    
    logger.info(f"✓ Test message sent successfully")
    logger.info(f"  Topic: {record_metadata.topic}")
    logger.info(f"  Partition: {record_metadata.partition}")
    logger.info(f"  Offset: {record_metadata.offset}")
    logger.info(f"  Timestamp: {record_metadata.timestamp}")
    
    test_results['kafka']['details']['message_sent'] = True
    test_results['kafka']['details']['message_offset'] = record_metadata.offset
    
    producer.flush()
    producer.close()
    
    # Test 1.4: Consumer - Read Test Message
    logger.info("\nTesting Kafka Consumer...")
    consumer = KafkaConsumer(
        topic_name,
        bootstrap_servers=kafka_bootstrap,
        auto_offset_reset='earliest',
        enable_auto_commit=False,
        consumer_timeout_ms=10000,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        client_id='rh-bigdata-test-consumer'
    )
    
    messages_consumed = 0
    test_message_found = False
    
    for message in consumer:
        messages_consumed += 1
        if message.value.get('event_type') == 'TEST_EVENT':
            test_message_found = True
            logger.info(f"✓ Test message consumed successfully")
            logger.info(f"  Offset: {message.offset}")
            logger.info(f"  Partition: {message.partition}")
            logger.info(f"  Event Data: {message.value.get('event_data', {}).get('test_id')}")
            break
    
    consumer.close()
    
    test_results['kafka']['details']['message_consumed'] = test_message_found
    test_results['kafka']['details']['total_messages'] = messages_consumed
    
    logger.info(f"\n✓ Kafka connectivity tests PASSED")
    logger.info(f"  Messages sent: 1")
    logger.info(f"  Messages consumed: {messages_consumed}")
    test_results['kafka']['status'] = 'SUCCESS'
    
    admin_client.close()

except Exception as e:
    logger.error(f"✗ Kafka test FAILED: {e}", exc_info=True)
    test_results['kafka']['status'] = 'FAILED'
    test_results['kafka']['error'] = str(e)

# ===========================================================================
# TEST 2: MONGODB CONNECTIVITY & DOCUMENT OPERATIONS
# ===========================================================================
logger.info("\n[TEST 2] MONGODB CONNECTIVITY")
logger.info("-" * 80)

try:
    from pymongo import MongoClient
    from pymongo.errors import ConnectionFailure, OperationFailure
    
    mongo_host = os.getenv('MONGO_HOST', 'localhost')
    mongo_port = int(os.getenv('MONGO_PORT', 27017))
    mongo_user = os.getenv('MONGO_ROOT_USER', 'admin')
    mongo_password = os.getenv('MONGO_ROOT_PASSWORD', 'mongodb_rh_2026')
    mongo_database = os.getenv('MONGO_DATABASE', 'rh_events')
    mongo_collection = os.getenv('MONGO_COLLECTION_EVENTS', 'hr_events')
    
    logger.info(f"Connecting to MongoDB: {mongo_host}:{mongo_port}")
    
    # Test 2.1: Connection
    client = MongoClient(
        host=mongo_host,
        port=mongo_port,
        username=mongo_user,
        password=mongo_password,
        serverSelectionTimeoutMS=5000
    )
    
    # Test connection
    client.admin.command('ping')
    logger.info("✓ Connected to MongoDB")
    
    # Get server info
    server_info = client.server_info()
    logger.info(f"  MongoDB Version: {server_info.get('version')}")
    test_results['mongodb']['details']['server_version'] = server_info.get('version')
    test_results['mongodb']['details']['connected'] = True
    
    # Test 2.2: Database and Collection Access
    db = client[mongo_database]
    collection = db[mongo_collection]
    
    logger.info(f"\nAccessing database: {mongo_database}")
    logger.info(f"Accessing collection: {mongo_collection}")
    
    # Test 2.3: Insert Test Document
    logger.info("\nInserting test document...")
    test_document = {
        'event_type': 'TEST_EVENT',
        'event_timestamp': datetime.utcnow(),
        'event_source': 'connectivity_test',
        'event_data': {
            'test_id': 'mongodb_test_001',
            'employee_id': 999,
            'action': 'TEST_INSERT',
            'description': 'MongoDB connectivity test from RH-BigData'
        },
        'metadata': {
            'test': True,
            'created_at': datetime.utcnow().isoformat()
        }
    }
    
    insert_result = collection.insert_one(test_document)
    logger.info(f"✓ Document inserted successfully")
    logger.info(f"  Document ID: {insert_result.inserted_id}")
    test_results['mongodb']['details']['document_inserted'] = True
    test_results['mongodb']['details']['document_id'] = str(insert_result.inserted_id)
    
    # Test 2.4: Read Test Document
    logger.info("\nReading test document...")
    retrieved_doc = collection.find_one({'_id': insert_result.inserted_id})
    
    if retrieved_doc:
        logger.info(f"✓ Document retrieved successfully")
        logger.info(f"  Event Type: {retrieved_doc.get('event_type')}")
        logger.info(f"  Test ID: {retrieved_doc.get('event_data', {}).get('test_id')}")
        test_results['mongodb']['details']['document_retrieved'] = True
    
    # Test 2.5: Count Documents
    doc_count = collection.count_documents({})
    logger.info(f"\nTotal documents in collection: {doc_count}")
    test_results['mongodb']['details']['total_documents'] = doc_count
    
    logger.info(f"\n✓ MongoDB connectivity tests PASSED")
    test_results['mongodb']['status'] = 'SUCCESS'
    
    client.close()

except Exception as e:
    logger.error(f"✗ MongoDB test FAILED: {e}", exc_info=True)
    test_results['mongodb']['status'] = 'FAILED'
    test_results['mongodb']['error'] = str(e)

# ===========================================================================
# TEST 3: REDIS CONNECTIVITY & KEY-VALUE OPERATIONS
# ===========================================================================
logger.info("\n[TEST 3] REDIS CONNECTIVITY")
logger.info("-" * 80)

try:
    import redis
    
    redis_host = os.getenv('REDIS_HOST', 'localhost')
    redis_port = int(os.getenv('REDIS_PORT', 6379))
    redis_password = os.getenv('REDIS_PASSWORD', 'redis_rh_2026')
    redis_db = int(os.getenv('REDIS_DB', 0))
    
    logger.info(f"Connecting to Redis: {redis_host}:{redis_port}")
    
    # Test 3.1: Connection
    r = redis.Redis(
        host=redis_host,
        port=redis_port,
        password=redis_password,
        db=redis_db,
        decode_responses=True,
        socket_timeout=5
    )
    
    # Test connection
    r.ping()
    logger.info("✓ Connected to Redis")
    
    # Get server info
    redis_info = r.info('server')
    logger.info(f"  Redis Version: {redis_info.get('redis_version')}")
    test_results['redis']['details']['server_version'] = redis_info.get('redis_version')
    test_results['redis']['details']['connected'] = True
    
    # Test 3.2: Write Key-Value
    logger.info("\nTesting key-value operations...")
    test_key = 'rh:test:connectivity'
    test_value = json.dumps({
        'test_id': 'redis_test_001',
        'timestamp': datetime.utcnow().isoformat(),
        'message': 'Redis connectivity test from RH-BigData'
    })
    
    r.set(test_key, test_value, ex=3600)  # Expire in 1 hour
    logger.info(f"✓ Key set: {test_key}")
    test_results['redis']['details']['key_set'] = True
    
    # Test 3.3: Read Key-Value
    retrieved_value = r.get(test_key)
    if retrieved_value:
        retrieved_data = json.loads(retrieved_value)
        logger.info(f"✓ Key retrieved: {test_key}")
        logger.info(f"  Test ID: {retrieved_data.get('test_id')}")
        test_results['redis']['details']['key_retrieved'] = True
    
    # Test 3.4: Counter Operations (for KPI caching)
    logger.info("\nTesting counter operations (KPI simulation)...")
    counter_key = 'rh:kpi:test:employee_count'
    
    r.set(counter_key, 25)  # Initial employee count
    r.incr(counter_key)     # Increment
    counter_value = r.get(counter_key)
    
    logger.info(f"✓ Counter operations successful")
    logger.info(f"  Counter key: {counter_key}")
    logger.info(f"  Counter value: {counter_value}")
    test_results['redis']['details']['counter_operations'] = True
    
    # Test 3.5: Hash Operations (for structured KPIs)
    logger.info("\nTesting hash operations (structured KPIs)...")
    hash_key = 'rh:kpi:test:department_stats'
    
    r.hset(hash_key, mapping={
        'total_employees': 25,
        'total_departments': 12,
        'avg_salary': 3850.00,
        'last_update': datetime.utcnow().isoformat()
    })
    
    hash_data = r.hgetall(hash_key)
    logger.info(f"✓ Hash operations successful")
    logger.info(f"  Hash key: {hash_key}")
    logger.info(f"  Fields: {len(hash_data)}")
    test_results['redis']['details']['hash_operations'] = True
    
    # Test 3.6: Get DB Size
    db_size = r.dbsize()
    logger.info(f"\nTotal keys in database: {db_size}")
    test_results['redis']['details']['total_keys'] = db_size
    
    logger.info(f"\n✓ Redis connectivity tests PASSED")
    test_results['redis']['status'] = 'SUCCESS'

except Exception as e:
    logger.error(f"✗ Redis test FAILED: {e}", exc_info=True)
    test_results['redis']['status'] = 'FAILED'
    test_results['redis']['error'] = str(e)

# ===========================================================================
# FINAL SUMMARY
# ===========================================================================
logger.info("\n" + "=" * 80)
logger.info("TEST RESULTS SUMMARY")
logger.info("=" * 80)

all_passed = True
for component, result in test_results.items():
    status_icon = "✓" if result['status'] == 'SUCCESS' else "✗"
    logger.info(f"{status_icon} {component.upper()}: {result['status']}")
    
    if result['status'] != 'SUCCESS':
        all_passed = False
        if 'error' in result:
            logger.error(f"  Error: {result['error']}")

logger.info("=" * 80)

if all_passed:
    logger.info("✓ ALL STREAMING INFRASTRUCTURE TESTS PASSED")
    logger.info("\n[NEXT STEPS]")
    logger.info("1. Kafka broker is ready on localhost:9092")
    logger.info("2. Topic 'rh-events' is created and operational")
    logger.info("3. MongoDB is ready on localhost:27017")
    logger.info("4. Redis is ready on localhost:6379")
    logger.info("\nYou can now proceed to:")
    logger.info("  - Create Kafka Producer (streaming/odoo_kafka_producer.py)")
    logger.info("  - Create Spark Structured Streaming consumer")
    sys.exit(0)
else:
    logger.error("✗ SOME TESTS FAILED - Review errors above")
    sys.exit(1)
