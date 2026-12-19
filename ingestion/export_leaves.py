"""
Extract Employee Leaves/Absences Data from Odoo
Exports leave types, leave requests, and leave allocations
"""

import xmlrpc.client
import json
import sys
from pathlib import Path
from datetime import datetime, timezone

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from ingestion.odoo_connection import get_odoo_connection
from automation.etl_logger import get_etl_logger

# Initialize logger
logger = get_etl_logger('export_leaves')

logger.info("=" * 60)
logger.info("RH-BigData: Employee Leaves Extraction")
logger.info("=" * 60)

# Connect to Odoo using centralized configuration
logger.info("Connecting to Odoo...")
try:
    models, database, uid, password = get_odoo_connection()
    logger.info("Connected to Odoo")
except Exception as e:
    logger.error(f"Failed to connect to Odoo: {e}", exc_info=True)
    raise

# Extract Leave Types
logger.info("Extracting leave types...")
leave_types = models.execute_kw(
    database, uid, password,
    'hr.leave.type',
    'search_read',
    [[]],
    {
        'fields': ['id', 'name', 'request_unit'],
        'order': 'id asc'
    }
)
logger.info(f"Found {len(leave_types)} leave types")

# Extract Leave Requests
logger.info("Extracting leave requests...")
leaves = models.execute_kw(
    database, uid, password,
    'hr.leave',
    'search_read',
    [[]],
    {
        'fields': [
            'id',
            'name',
            'employee_id',
            'holiday_status_id',
            'state',
            'date_from',
            'date_to',
            'number_of_days',
            'request_date_from',
            'request_date_to'
        ],
        'order': 'employee_id, date_from'
    }
)
logger.info(f"Found {len(leaves)} leave requests")

# Extract Leave Allocations
logger.info("Extracting leave allocations...")
allocations = models.execute_kw(
    database, uid, password,
    'hr.leave.allocation',
    'search_read',
    [[]],
    {
        'fields': [
            'id',
            'name',
            'employee_id',
            'holiday_status_id',
            'state',
            'date_from',
            'date_to',
            'number_of_days',
            'allocation_type'
        ],
        'order': 'employee_id, date_from'
    }
)
logger.info(f"Found {len(allocations)} leave allocations")

# Prepare data structure
logger.info("Preparing data structure...")
data = {
    'source': 'Odoo HR Leaves',
    'database': database,
    'extracted_at': datetime.now(timezone.utc).isoformat(),
    'leave_types': leave_types,
    'leaves': leaves,
    'allocations': allocations,
    'summary': {
        'total_leave_types': len(leave_types),
        'total_leaves': len(leaves),
        'total_allocations': len(allocations)
    }
}

# Save to Data Lake
output_dir = Path("data-lake") / "raw"
output_dir.mkdir(parents=True, exist_ok=True)

timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
output_file = output_dir / f"leaves_{timestamp}.json"

logger.info(f"Saving data to {output_file}...")

with open(output_file, 'w', encoding='utf-8') as f:
    json.dump(data, f, ensure_ascii=False, indent=4)

logger.info("=" * 60)
logger.info("Extraction completed!")
logger.info(f"File: {output_file}")
logger.info("Summary:")
logger.info(f"  - Leave Types: {len(leave_types)}")
logger.info(f"  - Leave Requests: {len(leaves)}")
logger.info(f"  - Leave Allocations: {len(allocations)}")
logger.info("=" * 60)
