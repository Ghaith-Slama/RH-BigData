"""
RH-BigData: Kafka Producer for Odoo HR Events
Detects employee creation/modification in Odoo and publishes to Kafka topic 'rh-events'
"""

import sys
import os
import json
import uuid
import argparse
import time
from pathlib import Path
from datetime import datetime, timezone
from typing import Dict, List, Optional
from dotenv import load_dotenv

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from ingestion.odoo_connection import get_odoo_connection
from automation.etl_logger import get_etl_logger

# Initialize logger
logger = get_etl_logger('odoo_kafka_producer')

# Kafka imports
try:
    from kafka import KafkaProducer
    from kafka.errors import KafkaError, KafkaTimeoutError
except ImportError:
    logger.error("kafka-python not installed. Run: pip install kafka-python")
    sys.exit(1)

# Load environment variables
load_dotenv()


class OdooKafkaProducer:
    """
    Kafka producer for Odoo HR events with watermark-based change detection
    """
    
    SCHEMA_VERSION = "1.0.0"
    STATE_FILE = Path(__file__).parent / "state" / "odoo_watermark.json"
    
    def __init__(self):
        self.kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.kafka_topic = os.getenv('KAFKA_TOPIC_RH_EVENTS', 'rh-events')
        
        self.producer = None
        self.odoo_models = None
        self.odoo_database = None
        self.odoo_uid = None
        self.odoo_password = None
        
        # Ensure state directory exists
        self.STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    
    def connect_kafka(self):
        """Initialize Kafka producer"""
        logger.info(f"Connecting to Kafka broker: {self.kafka_bootstrap}")
        
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.kafka_bootstrap,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: str(k).encode('utf-8') if k else None,
                acks='all',  # Wait for all replicas
                retries=3,
                max_in_flight_requests_per_connection=1,  # Ensure ordering
                request_timeout_ms=30000,
                compression_type='gzip',
                client_id='rh-bigdata-odoo-producer'
            )
            logger.info("✓ Kafka producer connected")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {e}", exc_info=True)
            return False
    
    def connect_odoo(self):
        """Initialize Odoo connection"""
        logger.info("Connecting to Odoo...")
        
        try:
            self.odoo_models, self.odoo_database, self.odoo_uid, self.odoo_password = get_odoo_connection()
            logger.info(f"✓ Odoo connection established (UID: {self.odoo_uid})")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to Odoo: {e}", exc_info=True)
            return False
    
    def load_watermark(self) -> Optional[str]:
        """Load last processed timestamp from state file"""
        if not self.STATE_FILE.exists():
            logger.info("No watermark file found - this is the first run")
            return None
        
        try:
            with open(self.STATE_FILE, 'r') as f:
                state = json.load(f)
                watermark = state.get('last_write_date')
                logger.info(f"Loaded watermark: {watermark}")
                return watermark
        except Exception as e:
            logger.warning(f"Failed to load watermark: {e}")
            return None
    
    def save_watermark(self, timestamp: str):
        """Save last processed timestamp to state file"""
        try:
            state = {
                'last_write_date': timestamp,
                'updated_at': datetime.now(timezone.utc).isoformat(),
                'producer_version': self.SCHEMA_VERSION
            }
            
            with open(self.STATE_FILE, 'w') as f:
                json.dump(state, f, indent=4)
            
            logger.info(f"Watermark saved: {timestamp}")
        except Exception as e:
            logger.error(f"Failed to save watermark: {e}", exc_info=True)
    
    def fetch_employees_since_watermark(self, watermark: Optional[str]) -> List[Dict]:
        """
        Fetch employees modified since watermark
        
        Args:
            watermark: ISO 8601 timestamp or None for first run
        
        Returns:
            List of employee dictionaries with metadata
        """
        try:
            # Build domain filter
            domain = []
            if watermark:
                # Only fetch employees modified after watermark
                domain.append(('write_date', '>', watermark))
            
            # Fetch employees
            employees = self.odoo_models.execute_kw(
                self.odoo_database,
                self.odoo_uid,
                self.odoo_password,
                'hr.employee',
                'search_read',
                [domain],
                {
                    'fields': [
                        'id',
                        'name',
                        'department_id',
                        'job_title',
                        'work_email',
                        'work_phone',
                        'create_date',
                        'write_date'
                    ],
                    'order': 'write_date asc',
                    'limit': 1000
                }
            )
            
            if watermark:
                logger.info(f"Found {len(employees)} employees modified since {watermark}")
            else:
                logger.info(f"First run: found {len(employees)} total employees")
                logger.warning("⚠ First run detected: not publishing historical employees as 'CREATED' events")
                logger.warning("⚠ Only future changes will be published")
            
            return employees
        
        except Exception as e:
            logger.error(f"Failed to fetch employees from Odoo: {e}", exc_info=True)
            return []
    
    def determine_event_type(self, employee: Dict, watermark: Optional[str]) -> str:
        """
        Determine if employee was created or updated
        
        Logic:
        - If create_date == write_date: CREATED
        - If create_date < write_date: UPDATED
        - Special case: first run returns None (don't publish historical data)
        """
        create_date = employee.get('create_date')
        write_date = employee.get('write_date')
        
        # First run: don't treat existing employees as "created"
        if watermark is None:
            return None
        
        # Both dates must exist
        if not create_date or not write_date:
            return 'EMPLOYEE_UPDATED'  # Safe default
        
        # Compare timestamps
        if create_date == write_date:
            return 'EMPLOYEE_CREATED'
        else:
            return 'EMPLOYEE_UPDATED'
    
    def build_event(self, employee: Dict, event_type: str) -> Dict:
        """Build standardized Kafka event from employee data"""
        event_id = str(uuid.uuid4())
        event_timestamp = datetime.now(timezone.utc).isoformat()
        
        # Extract department info
        dept_id = None
        dept_name = None
        if employee.get('department_id'):
            if isinstance(employee['department_id'], list) and len(employee['department_id']) >= 2:
                dept_id = employee['department_id'][0]
                dept_name = employee['department_id'][1]
        
        event = {
            'event_id': event_id,
            'event_type': event_type,
            'event_timestamp': event_timestamp,
            'event_source': 'odoo',
            'employee_id': employee['id'],
            'event_data': {
                'name': employee.get('name'),
                'department_id': dept_id,
                'department_name': dept_name,
                'job_title': employee.get('job_title'),
                'work_email': employee.get('work_email'),
                'work_phone': employee.get('work_phone'),
                'odoo_create_date': employee.get('create_date'),
                'odoo_write_date': employee.get('write_date')
            },
            'schema_version': self.SCHEMA_VERSION
        }
        
        return event
    
    def publish_event(self, event: Dict) -> bool:
        """Publish event to Kafka topic"""
        try:
            employee_id = event['employee_id']
            
            # Use employee_id as key to maintain ordering per employee
            future = self.producer.send(
                self.kafka_topic,
                key=employee_id,
                value=event
            )
            
            # Wait for confirmation
            record_metadata = future.get(timeout=10)
            
            logger.info(
                f"✓ Event published: {event['event_type']} | "
                f"Employee {employee_id} | "
                f"Partition {record_metadata.partition} | "
                f"Offset {record_metadata.offset}"
            )
            
            return True
        
        except KafkaTimeoutError:
            logger.error(f"Kafka timeout publishing event for employee {event['employee_id']}")
            return False
        except Exception as e:
            logger.error(f"Failed to publish event: {e}", exc_info=True)
            return False
    
    def run_simulate_mode(self, count: int = 3):
        """
        Simulate mode: generate and publish test HR events
        
        Args:
            count: Number of test events to generate
        """
        logger.info("=" * 80)
        logger.info("MODE: SIMULATE - Generating test events")
        logger.info("=" * 80)
        
        if not self.connect_kafka():
            logger.error("Cannot proceed without Kafka connection")
            return False
        
        test_events = []
        
        for i in range(1, count + 1):
            event_type = 'EMPLOYEE_CREATED' if i % 2 == 1 else 'EMPLOYEE_UPDATED'
            
            event = {
                'event_id': str(uuid.uuid4()),
                'event_type': event_type,
                'event_timestamp': datetime.now(timezone.utc).isoformat(),
                'event_source': 'odoo_simulator',  # Clearly marked as simulation
                'employee_id': 9000 + i,  # High IDs to avoid conflicts
                'event_data': {
                    'name': f'Test Employee {i:03d}',
                    'department_id': 100 + (i % 5),
                    'department_name': f'Test Department {i % 5}',
                    'job_title': f'Test Position {i}',
                    'work_email': f'test{i}@simulation.local',
                    'work_phone': None,
                    'odoo_create_date': datetime.now(timezone.utc).isoformat(),
                    'odoo_write_date': datetime.now(timezone.utc).isoformat(),
                    '_is_simulation': True  # Flag for downstream consumers
                },
                'schema_version': self.SCHEMA_VERSION
            }
            
            test_events.append(event)
        
        # Publish events
        published_count = 0
        failed_count = 0
        
        for event in test_events:
            logger.info(f"Publishing simulation event {event['event_type']} for employee {event['employee_id']}...")
            
            if self.publish_event(event):
                published_count += 1
            else:
                failed_count += 1
            
            time.sleep(0.1)  # Small delay between events
        
        # Flush producer
        self.producer.flush()
        
        logger.info("=" * 80)
        logger.info(f"Simulation complete: {published_count} published, {failed_count} failed")
        logger.info("=" * 80)
        
        return failed_count == 0
    
    def run_poll_mode(self, continuous: bool = False, interval: int = 60):
        """
        Poll mode: detect real changes in Odoo and publish events
        
        Args:
            continuous: If True, run continuously with interval
            interval: Seconds between polls (only for continuous mode)
        """
        logger.info("=" * 80)
        logger.info(f"MODE: POLL {'CONTINUOUS' if continuous else 'ONCE'}")
        logger.info("=" * 80)
        
        # Connect to both systems
        if not self.connect_odoo():
            logger.error("Cannot proceed without Odoo connection")
            return False
        
        if not self.connect_kafka():
            logger.error("Cannot proceed without Kafka connection")
            return False
        
        poll_count = 0
        
        while True:
            poll_count += 1
            logger.info(f"\n[POLL #{poll_count}] Starting at {datetime.now().isoformat()}")
            logger.info("-" * 80)
            
            try:
                # Load watermark
                watermark = self.load_watermark()
                
                # Fetch employees since watermark
                employees = self.fetch_employees_since_watermark(watermark)
                
                if not employees:
                    logger.info("No new or modified employees found")
                else:
                    published_count = 0
                    skipped_count = 0
                    failed_count = 0
                    
                    new_watermark = watermark
                    
                    for employee in employees:
                        # Determine event type
                        event_type = self.determine_event_type(employee, watermark)
                        
                        # Skip historical employees on first run
                        if event_type is None:
                            skipped_count += 1
                            # Still update watermark
                            new_watermark = employee['write_date']
                            continue
                        
                        # Build event
                        event = self.build_event(employee, event_type)
                        
                        logger.info(
                            f"Processing {event_type} for employee {employee['id']} "
                            f"({employee['name']})"
                        )
                        
                        # Publish event
                        if self.publish_event(event):
                            published_count += 1
                        else:
                            failed_count += 1
                        
                        # Update watermark to latest write_date
                        new_watermark = employee['write_date']
                        
                        time.sleep(0.05)  # Small delay between events
                    
                    # Flush producer
                    self.producer.flush()
                    
                    # Save new watermark
                    if new_watermark:
                        self.save_watermark(new_watermark)
                    
                    logger.info("-" * 80)
                    logger.info(
                        f"Poll #{poll_count} complete: "
                        f"{published_count} published, "
                        f"{skipped_count} skipped (first run), "
                        f"{failed_count} failed"
                    )
            
            except Exception as e:
                logger.error(f"Error during poll: {e}", exc_info=True)
            
            # Exit if not continuous
            if not continuous:
                break
            
            # Wait for next poll
            logger.info(f"\nWaiting {interval}s until next poll...")
            time.sleep(interval)
        
        return True
    
    def close(self):
        """Close connections"""
        if self.producer:
            self.producer.close()
            logger.info("Kafka producer closed")


def main():
    parser = argparse.ArgumentParser(
        description='Odoo to Kafka HR Events Producer',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Simulate 5 test events
  python streaming/odoo_kafka_producer.py simulate --count 5
  
  # Poll Odoo once for changes
  python streaming/odoo_kafka_producer.py poll
  
  # Continuously poll Odoo every 30 seconds
  python streaming/odoo_kafka_producer.py poll --continuous --interval 30
        """
    )
    
    subparsers = parser.add_subparsers(dest='mode', help='Execution mode')
    
    # Simulate mode
    simulate_parser = subparsers.add_parser('simulate', help='Generate test events')
    simulate_parser.add_argument(
        '--count',
        type=int,
        default=3,
        help='Number of test events to generate (default: 3)'
    )
    
    # Poll mode
    poll_parser = subparsers.add_parser('poll', help='Poll Odoo for real changes')
    poll_parser.add_argument(
        '--continuous',
        action='store_true',
        help='Run continuously with interval'
    )
    poll_parser.add_argument(
        '--interval',
        type=int,
        default=60,
        help='Seconds between polls in continuous mode (default: 60)'
    )
    
    args = parser.parse_args()
    
    if not args.mode:
        parser.print_help()
        sys.exit(1)
    
    producer = OdooKafkaProducer()
    
    try:
        if args.mode == 'simulate':
            success = producer.run_simulate_mode(count=args.count)
        elif args.mode == 'poll':
            success = producer.run_poll_mode(
                continuous=args.continuous,
                interval=args.interval
            )
        else:
            logger.error(f"Unknown mode: {args.mode}")
            success = False
        
        sys.exit(0 if success else 1)
    
    except KeyboardInterrupt:
        logger.info("\n\nInterrupted by user")
        sys.exit(0)
    
    finally:
        producer.close()


if __name__ == "__main__":
    main()
