"""
RH-BigData: Comprehensive Kafka + Spark Streaming Fix Verification
Tests complete end-to-end streaming with latency measurement
"""

import sys
import os
import json
import time
import uuid
from pathlib import Path
from datetime import datetime, timezone
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).parent.parent))
from automation.etl_logger import get_etl_logger
from pymongo import MongoClient
from kafka import KafkaProducer, KafkaAdminClient
from kafka.admin import NewTopic

load_dotenv()
logger = get_etl_logger('kafka_spark_fix_verification')


class KafkaSparkFixVerification:
    """Verify Kafka advertised listeners fix and Spark streaming"""
    
    def __init__(self):
        self.kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.kafka_topic = os.getenv('KAFKA_TOPIC_RH_EVENTS', 'rh-events')
        
        self.mongo_host = os.getenv('MONGO_HOST', 'localhost')
        self.mongo_port = int(os.getenv('MONGO_PORT', 27017))
        self.mongo_user = os.getenv('MONGO_ROOT_USER', 'admin')
        self.mongo_password = os.getenv('MONGO_ROOT_PASSWORD')
        self.mongo_database = os.getenv('MONGO_DATABASE', 'rh_events')
        self.mongo_collection = 'processed_hr_events'
        
        self.test_session = f'fix_verification_{int(time.time())}_{uuid.uuid4().hex[:6]}'
        
        self.kafka_producer = None
        self.mongo_client = None
    
    def step1_verify_kafka_accessible(self):
        """Step 1: Verify Kafka is accessible from localhost"""
        logger.info("=" * 80)
        logger.info("STEP 1: Verify Kafka Accessible from Localhost")
        logger.info("=" * 80)
        
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=self.kafka_bootstrap,
                request_timeout_ms=10000
            )
            
            # List topics
            topics = admin.list_topics()
            logger.info(f"✓ Connected to Kafka at {self.kafka_bootstrap}")
            logger.info(f"✓ Found {len(topics)} topics")
            
            if self.kafka_topic in topics:
                logger.info(f"✓ Topic '{self.kafka_topic}' exists")
                
                # Get topic details
                topic_metadata = admin.describe_topics([self.kafka_topic])
                for topic in topic_metadata:
                    logger.info(f"  Partitions: {len(topic['partitions'])}")
                    logger.info(f"  Replication factor: {topic['partitions'][0]['replicas']}")
            else:
                logger.warning(f"⚠ Topic '{self.kafka_topic}' does not exist")
            
            admin.close()
            return True
            
        except Exception as e:
            logger.error(f"✗ Kafka connection failed: {e}")
            return False
    
    def step2_verify_mongodb_accessible(self):
        """Step 2: Verify MongoDB is accessible"""
        logger.info("\n" + "=" * 80)
        logger.info("STEP 2: Verify MongoDB Accessible")
        logger.info("=" * 80)
        
        try:
            self.mongo_client = MongoClient(
                host=self.mongo_host,
                port=self.mongo_port,
                username=self.mongo_user,
                password=self.mongo_password,
                serverSelectionTimeoutMS=5000
            )
            self.mongo_client.admin.command('ping')
            
            db = self.mongo_client[self.mongo_database]
            collection = db[self.mongo_collection]
            
            count = collection.count_documents({})
            logger.info(f"✓ Connected to MongoDB at {self.mongo_host}:{self.mongo_port}")
            logger.info(f"✓ Database '{self.mongo_database}' accessible")
            logger.info(f"✓ Collection '{self.mongo_collection}' has {count} documents")
            
            return True
            
        except Exception as e:
            logger.error(f"✗ MongoDB connection failed: {e}")
            return False
    
    def step3_publish_test_events(self, count=5):
        """Step 3: Publish test events to Kafka"""
        logger.info("\n" + "=" * 80)
        logger.info(f"STEP 3: Publish {count} Test Events to Kafka")
        logger.info("=" * 80)
        
        try:
            self.kafka_producer = KafkaProducer(
                bootstrap_servers=self.kafka_bootstrap,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: str(k).encode('utf-8') if k else None,
                acks='all'
            )
            
            event_data = []
            
            for i in range(count):
                event_id = str(uuid.uuid4())
                publish_time = datetime.now(timezone.utc)
                
                event = {
                    'event_id': event_id,
                    'event_type': 'FIX_VERIFICATION_TEST',
                    'event_timestamp': publish_time.isoformat(),
                    'event_source': 'fix_verification',
                    'employee_id': 10000 + i,
                    'event_data': {
                        'name': f'Fix Test Employee {i+1}',
                        'department_id': 1000,
                        'department_name': 'Fix Verification',
                        'job_title': 'Test Engineer',
                        '_is_test': True,
                        '_test_session': self.test_session,
                        '_publish_timestamp': publish_time.isoformat(),
                        '_sequence': i + 1
                    },
                    'schema_version': '1.0.0'
                }
                
                future = self.kafka_producer.send(
                    self.kafka_topic,
                    key=event['employee_id'],
                    value=event
                )
                
                # Wait for acknowledgment
                record_metadata = future.get(timeout=10)
                
                event_data.append({
                    'event_id': event_id,
                    'publish_time': publish_time,
                    'sequence': i + 1,
                    'partition': record_metadata.partition,
                    'offset': record_metadata.offset
                })
                
                logger.info(f"  Event {i+1}/{count}: Published to partition {record_metadata.partition}, offset {record_metadata.offset}")
            
            self.kafka_producer.flush()
            logger.info(f"✓ Successfully published {count} events")
            
            return event_data
            
        except Exception as e:
            logger.error(f"✗ Failed to publish events: {e}")
            return None
    
    def step4_wait_for_spark_processing(self, event_data, max_wait=180):
        """Step 4: Wait for Spark to process events and write to MongoDB"""
        logger.info("\n" + "=" * 80)
        logger.info(f"STEP 4: Wait for Spark Processing (max {max_wait}s)")
        logger.info("=" * 80)
        logger.info("Note: Spark trigger interval is 10 seconds")
        logger.info("      First batch may take 20-30 seconds to initialize")
        
        db = self.mongo_client[self.mongo_database]
        collection = db[self.mongo_collection]
        
        start_wait = time.time()
        found_events = {}
        last_check = 0
        
        while len(found_events) < len(event_data):
            elapsed = time.time() - start_wait
            
            if elapsed > max_wait:
                logger.warning(f"⚠ Timeout: Found {len(found_events)}/{len(event_data)} events after {elapsed:.1f}s")
                break
            
            # Check every 2 seconds
            if elapsed - last_check >= 2:
                for item in event_data:
                    if item['event_id'] in found_events:
                        continue
                    
                    doc = collection.find_one({'event_id': item['event_id']})
                    if doc:
                        processing_time = doc.get('processing_timestamp')
                        if processing_time:
                            if isinstance(processing_time, str):
                                processing_time = datetime.fromisoformat(processing_time.replace('Z', '+00:00'))
                            
                            latency_sec = (processing_time - item['publish_time']).total_seconds()
                            found_events[item['event_id']] = {
                                'sequence': item['sequence'],
                                'publish_time': item['publish_time'].isoformat(),
                                'processing_time': processing_time.isoformat(),
                                'latency_seconds': round(latency_sec, 3),
                                'partition': item['partition'],
                                'offset': item['offset']
                            }
                            
                            logger.info(f"  Event {item['sequence']}/{len(event_data)}: Latency {latency_sec:.2f}s")
                
                last_check = elapsed
            
            time.sleep(0.5)
        
        total_wait = time.time() - start_wait
        
        logger.info(f"\n{'✓' if len(found_events) == len(event_data) else '⚠'} Found {len(found_events)}/{len(event_data)} events in {total_wait:.1f}s")
        
        return found_events, total_wait
    
    def step5_analyze_results(self, event_data, found_events, total_wait):
        """Step 5: Analyze results and generate report"""
        logger.info("\n" + "=" * 80)
        logger.info("STEP 5: Results Analysis")
        logger.info("=" * 80)
        
        success = len(found_events) == len(event_data)
        
        results = {
            'timestamp': datetime.now().isoformat(),
            'test_session': self.test_session,
            'kafka_config_verified': True,
            'mongodb_verified': True,
            'events_published': len(event_data),
            'events_processed': len(found_events),
            'events_missing': len(event_data) - len(found_events),
            'total_wait_time_sec': round(total_wait, 2),
            'test_status': 'PASSED' if success else 'PARTIAL',
            'events_detail': list(found_events.values())
        }
        
        if found_events:
            latencies = [e['latency_seconds'] for e in found_events.values()]
            latencies.sort()
            
            results['latency_statistics'] = {
                'min_sec': round(min(latencies), 3),
                'max_sec': round(max(latencies), 3),
                'mean_sec': round(sum(latencies) / len(latencies), 3),
                'median_sec': round(latencies[len(latencies) // 2], 3),
                'count': len(latencies)
            }
            
            logger.info("\nLatency Statistics:")
            logger.info(f"  Min:    {results['latency_statistics']['min_sec']}s")
            logger.info(f"  Max:    {results['latency_statistics']['max_sec']}s")
            logger.info(f"  Mean:   {results['latency_statistics']['mean_sec']}s")
            logger.info(f"  Median: {results['latency_statistics']['median_sec']}s")
            
            if results['latency_statistics']['mean_sec'] < 15:
                logger.info("\n✓ EXCELLENT: Average latency < 15s (real-time streaming working)")
            elif results['latency_statistics']['mean_sec'] < 30:
                logger.info("\n✓ GOOD: Average latency < 30s (acceptable for near-real-time)")
            else:
                logger.info("\n⚠ WARNING: Average latency > 30s (may need optimization)")
        
        # Save results
        output_dir = Path(__file__).parent / 'results'
        output_dir.mkdir(exist_ok=True)
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        output_file = output_dir / f'kafka_spark_fix_verification_{timestamp}.json'
        
        with open(output_file, 'w') as f:
            json.dump(results, f, indent=2)
        
        logger.info(f"\n✓ Results saved: {output_file}")
        
        return results, success
    
    def step6_cleanup(self):
        """Step 6: Cleanup test events"""
        logger.info("\n" + "=" * 80)
        logger.info("STEP 6: Cleanup Test Events")
        logger.info("=" * 80)
        
        try:
            db = self.mongo_client[self.mongo_database]
            collection = db[self.mongo_collection]
            
            delete_result = collection.delete_many({
                'event_source': 'fix_verification',
                'event_data._test_session': self.test_session
            })
            
            logger.info(f"✓ Deleted {delete_result.deleted_count} test events from MongoDB")
            
        except Exception as e:
            logger.error(f"⚠ Cleanup error: {e}")
    
    def run_full_verification(self):
        """Run complete verification test"""
        logger.info("╔" + "=" * 78 + "╗")
        logger.info("║" + " " * 15 + "KAFKA + SPARK STREAMING FIX VERIFICATION" + " " * 22 + "║")
        logger.info("╚" + "=" * 78 + "╝")
        
        # Step 1: Verify Kafka
        if not self.step1_verify_kafka_accessible():
            logger.error("\n✗ FAILED: Cannot access Kafka")
            return False
        
        # Step 2: Verify MongoDB
        if not self.step2_verify_mongodb_accessible():
            logger.error("\n✗ FAILED: Cannot access MongoDB")
            return False
        
        # Step 3: Publish test events
        event_data = self.step3_publish_test_events(count=5)
        if not event_data:
            logger.error("\n✗ FAILED: Cannot publish events")
            return False
        
        # Step 4: Wait for Spark processing
        found_events, total_wait = self.step4_wait_for_spark_processing(event_data, max_wait=180)
        
        # Step 5: Analyze results
        results, success = self.step5_analyze_results(event_data, found_events, total_wait)
        
        # Step 6: Cleanup
        self.step6_cleanup()
        
        # Final verdict
        logger.info("\n" + "=" * 80)
        if success:
            logger.info("✓✓✓ VERIFICATION PASSED ✓✓✓")
            logger.info("Kafka advertised listeners are working correctly")
            logger.info("Spark Streaming is processing events successfully")
        else:
            logger.info("⚠⚠⚠ VERIFICATION PARTIAL ⚠⚠⚠")
            logger.info(f"Only {len(found_events)}/{len(event_data)} events processed")
            logger.info("Spark may still be initializing or experiencing delays")
        logger.info("=" * 80)
        
        return success
    
    def cleanup(self):
        """Close connections"""
        if self.kafka_producer:
            self.kafka_producer.close()
        if self.mongo_client:
            self.mongo_client.close()


def main():
    test = KafkaSparkFixVerification()
    
    try:
        success = test.run_full_verification()
        sys.exit(0 if success else 1)
    
    except Exception as e:
        logger.error(f"Test error: {e}", exc_info=True)
        sys.exit(1)
    
    finally:
        test.cleanup()


if __name__ == "__main__":
    main()
