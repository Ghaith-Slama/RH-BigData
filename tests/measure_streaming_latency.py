"""
RH-BigData: Real-time Streaming Latency Measurement
Measures actual end-to-end latency with small batch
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
from kafka import KafkaProducer

load_dotenv()
logger = get_etl_logger('streaming_latency_test')


class StreamingLatencyTest:
    """Measure real Spark Streaming latency with small test batch"""
    
    def __init__(self):
        self.kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.kafka_topic = os.getenv('KAFKA_TOPIC_RH_EVENTS', 'rh-events')
        
        self.mongo_host = os.getenv('MONGO_HOST', 'localhost')
        self.mongo_port = int(os.getenv('MONGO_PORT', 27017))
        self.mongo_user = os.getenv('MONGO_ROOT_USER', 'admin')
        self.mongo_password = os.getenv('MONGO_ROOT_PASSWORD')
        self.mongo_database = os.getenv('MONGO_DATABASE', 'rh_events')
        self.mongo_collection = 'processed_hr_events'
        
        self.test_session = f'latency_test_{int(time.time())}_{uuid.uuid4().hex[:6]}'
        
        self.kafka_producer = None
        self.mongo_client = None
    
    def connect(self):
        """Connect to services"""
        self.kafka_producer = KafkaProducer(
            bootstrap_servers=self.kafka_bootstrap,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8') if k else None,
            acks='all'
        )
        
        self.mongo_client = MongoClient(
            host=self.mongo_host,
            port=self.mongo_port,
            username=self.mongo_user,
            password=self.mongo_password,
            serverSelectionTimeoutMS=5000
        )
        self.mongo_client.admin.command('ping')
        
        logger.info("✓ Connected to Kafka and MongoDB")
    
    def create_test_event(self, seq: int):
        """Create test event with precise timestamp"""
        event_id = str(uuid.uuid4())
        publish_time = datetime.now(timezone.utc)
        
        event = {
            'event_id': event_id,
            'event_type': 'LATENCY_TEST',
            'event_timestamp': publish_time.isoformat(),
            'event_source': 'latency_measurement',
            'employee_id': 9000 + seq,
            'event_data': {
                'name': f'Latency Test {seq}',
                'department_id': 900,
                'department_name': 'Latency Testing',
                'job_title': 'Test Engineer',
                '_is_simulation': True,
                '_test_session': self.test_session,
                '_publish_timestamp': publish_time.isoformat(),
                '_sequence': seq
            },
            'schema_version': '1.0.0'
        }
        
        return event_id, event, publish_time
    
    def run_latency_test(self, event_count: int = 10, max_wait: int = 180):
        """
        Measure streaming latency with small batch
        
        Args:
            event_count: Number of test events (default 10)
            max_wait: Maximum wait time in seconds (default 180)
        """
        logger.info("=" * 80)
        logger.info("STREAMING LATENCY MEASUREMENT TEST")
        logger.info("=" * 80)
        logger.info(f"Test session: {self.test_session}")
        logger.info(f"Events to publish: {event_count}")
        logger.info(f"Max wait time: {max_wait}s")
        
        # Publish events
        logger.info("\n[1/3] Publishing test events to Kafka...")
        event_data = []
        
        for i in range(event_count):
            event_id, event, publish_time = self.create_test_event(i + 1)
            
            self.kafka_producer.send(
                self.kafka_topic,
                key=event['employee_id'],
                value=event
            )
            
            event_data.append({
                'event_id': event_id,
                'publish_time': publish_time,
                'sequence': i + 1
            })
        
        self.kafka_producer.flush()
        logger.info(f"✓ Published {event_count} events")
        
        # Wait and check MongoDB
        logger.info(f"\n[2/3] Waiting for Spark to process (max {max_wait}s)...")
        logger.info("Note: Spark trigger interval is 10 seconds")
        
        db = self.mongo_client[self.mongo_database]
        collection = db[self.mongo_collection]
        
        start_wait = time.time()
        found_events = {}
        last_check = 0
        
        while len(found_events) < event_count:
            elapsed = time.time() - start_wait
            
            if elapsed > max_wait:
                logger.warning(f"⚠ Timeout: Found {len(found_events)}/{event_count} events")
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
                                'latency_seconds': round(latency_sec, 3)
                            }
                            
                            logger.info(f"  Event {item['sequence']}/{event_count}: {latency_sec:.2f}s latency")
                
                last_check = elapsed
            
            time.sleep(0.5)
        
        total_wait = time.time() - start_wait
        
        # Analysis
        logger.info(f"\n[3/3] Analysis")
        logger.info(f"Total wait time: {total_wait:.1f}s")
        logger.info(f"Events found: {len(found_events)}/{event_count}")
        
        if found_events:
            latencies = [e['latency_seconds'] for e in found_events.values()]
            latencies.sort()
            
            results = {
                'timestamp': datetime.now().isoformat(),
                'test_session': self.test_session,
                'events_published': event_count,
                'events_found': len(found_events),
                'events_missing': event_count - len(found_events),
                'total_wait_time_sec': round(total_wait, 2),
                'latency_statistics': {
                    'min_sec': round(min(latencies), 3),
                    'max_sec': round(max(latencies), 3),
                    'mean_sec': round(sum(latencies) / len(latencies), 3),
                    'median_sec': round(latencies[len(latencies) // 2], 3),
                    'count': len(latencies)
                },
                'events_detail': list(found_events.values())
            }
            
            logger.info("\nLatency Statistics:")
            logger.info(f"  Min: {results['latency_statistics']['min_sec']}s")
            logger.info(f"  Max: {results['latency_statistics']['max_sec']}s")
            logger.info(f"  Mean: {results['latency_statistics']['mean_sec']}s")
            logger.info(f"  Median: {results['latency_statistics']['median_sec']}s")
            
            # Save results
            output_dir = Path(__file__).parent / 'results'
            output_dir.mkdir(exist_ok=True)
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            output_file = output_dir / f'streaming_latency_{timestamp}.json'
            
            with open(output_file, 'w') as f:
                json.dump(results, f, indent=2)
            
            logger.info(f"\n✓ Results saved: {output_file}")
            
            # Cleanup
            logger.info("\nCleaning up test events...")
            delete_result = collection.delete_many({
                'event_source': 'latency_measurement',
                'event_data._test_session': self.test_session
            })
            logger.info(f"✓ Deleted {delete_result.deleted_count} test events")
            
            return results
        else:
            logger.error("No events found - Spark may not be processing")
            return None
    
    def cleanup(self):
        """Close connections"""
        if self.kafka_producer:
            self.kafka_producer.close()
        if self.mongo_client:
            self.mongo_client.close()


def main():
    import argparse
    parser = argparse.ArgumentParser(description='Measure Spark Streaming Latency')
    parser.add_argument('--events', type=int, default=10, help='Number of test events (default: 10)')
    parser.add_argument('--wait', type=int, default=180, help='Max wait time in seconds (default: 180)')
    args = parser.parse_args()
    
    test = StreamingLatencyTest()
    
    try:
        test.connect()
        results = test.run_latency_test(event_count=args.events, max_wait=args.wait)
        
        if results:
            logger.info("\n✓ Latency test completed successfully")
            sys.exit(0)
        else:
            logger.error("\n✗ Latency test failed")
            sys.exit(1)
    
    except Exception as e:
        logger.error(f"Test error: {e}", exc_info=True)
        sys.exit(1)
    
    finally:
        test.cleanup()


if __name__ == "__main__":
    main()
