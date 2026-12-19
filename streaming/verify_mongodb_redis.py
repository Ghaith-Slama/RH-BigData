"""
Verify MongoDB and Redis after streaming processing
"""

import sys
import os
from pathlib import Path
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).parent.parent))
from automation.etl_logger import get_etl_logger

load_dotenv()
logger = get_etl_logger('verify_storage')

from pymongo import MongoClient
import redis

logger.info("=" * 80)
logger.info("MONGODB & REDIS VERIFICATION")
logger.info("=" * 80)

# MongoDB
MONGO_HOST = os.getenv('MONGO_HOST', 'localhost')
MONGO_PORT = int(os.getenv('MONGO_PORT', 27017))
MONGO_USER = os.getenv('MONGO_ROOT_USER', 'admin')
MONGO_PASSWORD = os.getenv('MONGO_ROOT_PASSWORD', 'mongodb_rh_2026')
MONGO_DATABASE = os.getenv('MONGO_DATABASE', 'rh_events')
MONGO_COLLECTION = 'processed_hr_events'

logger.info(f"\n[MONGODB] Connecting to {MONGO_HOST}:{MONGO_PORT}")
mongo_client = MongoClient(
    host=MONGO_HOST, port=MONGO_PORT,
    username=MONGO_USER, password=MONGO_PASSWORD
)

db = mongo_client[MONGO_DATABASE]
collection = db[MONGO_COLLECTION]

# Count documents
total_docs = collection.count_documents({})
logger.info(f"✓ Total documents: {total_docs}")

# Count by event source
odoo_count = collection.count_documents({'event_source': 'odoo'})
simulator_count = collection.count_documents({'event_source': 'odoo_simulator'})

logger.info(f"  - Odoo events: {odoo_count}")
logger.info(f"  - Simulation events: {simulator_count}")

# Count by event type
created_count = collection.count_documents({'event_type': 'EMPLOYEE_CREATED'})
updated_count = collection.count_documents({'event_type': 'EMPLOYEE_UPDATED'})

logger.info(f"  - EMPLOYEE_CREATED: {created_count}")
logger.info(f"  - EMPLOYEE_UPDATED: {updated_count}")

# Show sample events
logger.info(f"\n[MONGODB] Sample events:")
for doc in collection.find().sort('processing_timestamp', -1).limit(3):
    logger.info(f"  - {doc['event_type']} | Employee {doc['employee_id']} | {doc['event_source']}")

mongo_client.close()

# Redis
REDIS_HOST = os.getenv('REDIS_HOST', 'localhost')
REDIS_PORT = int(os.getenv('REDIS_PORT', 6379))
REDIS_PASSWORD = os.getenv('REDIS_PASSWORD', 'redis_rh_2026')
REDIS_DB = int(os.getenv('REDIS_DB', 0))

logger.info(f"\n[REDIS] Connecting to {REDIS_HOST}:{REDIS_PORT}")
redis_client = redis.Redis(
    host=REDIS_HOST, port=REDIS_PORT,
    password=REDIS_PASSWORD, db=REDIS_DB,
    decode_responses=True
)

redis_client.ping()
logger.info("✓ Connected")

# Read KPIs
logger.info(f"\n[REDIS] Realtime KPIs:")
realtime_processed = redis_client.get('rh:kpi:realtime:events_processed') or '0'
realtime_created = redis_client.get('rh:kpi:realtime:employee_created') or '0'
realtime_updated = redis_client.get('rh:kpi:realtime:employee_updated') or '0'
realtime_last_ts = redis_client.get('rh:kpi:realtime:last_event_timestamp') or 'N/A'

logger.info(f"  - Events processed: {realtime_processed}")
logger.info(f"  - Employees created: {realtime_created}")
logger.info(f"  - Employees updated: {realtime_updated}")
logger.info(f"  - Last event timestamp: {realtime_last_ts}")

logger.info(f"\n[REDIS] Simulation KPIs:")
sim_processed = redis_client.get('rh:kpi:simulation:events_processed') or '0'
sim_created = redis_client.get('rh:kpi:simulation:employee_created') or '0'
sim_updated = redis_client.get('rh:kpi:simulation:employee_updated') or '0'

logger.info(f"  - Events processed: {sim_processed}")
logger.info(f"  - Employees created: {sim_created}")
logger.info(f"  - Employees updated: {sim_updated}")

redis_client.close()

logger.info("\n" + "=" * 80)
logger.info("✓ VERIFICATION COMPLETE")
logger.info("=" * 80)
