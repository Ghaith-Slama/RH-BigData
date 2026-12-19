"""
Extract Employee Attendance Data from Odoo
Exports attendance check-in/check-out records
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
logger = get_etl_logger('export_attendance')

logger.info("=" * 60)
logger.info("RH-BigData: Employee Attendance Extraction")
logger.info("=" * 60)

# Connect to Odoo using centralized configuration
logger.info("Connecting to Odoo...")
try:
    models, database, uid, password = get_odoo_connection()
    logger.info("Connected to Odoo")
except Exception as e:
    logger.error(f"Failed to connect to Odoo: {e}", exc_info=True)
    raise

# Extract Attendance Records
logger.info("Extracting attendance records...")
attendance = models.execute_kw(
    database, uid, password,
    'hr.attendance',
    'search_read',
    [[]],
    {
        'fields': [
            'id',
            'employee_id',
            'check_in',
            'check_out',
            'worked_hours'
        ],
        'order': 'employee_id, check_in'
    }
)
logger.info(f"Found {len(attendance)} attendance records")

# Calculate statistics
employees_with_attendance = len(set([a['employee_id'][0] for a in attendance if a.get('employee_id')]))
total_worked_hours = sum([a.get('worked_hours', 0) for a in attendance])

logger.info(f"Employees with attendance: {employees_with_attendance}")
logger.info(f"Total worked hours: {total_worked_hours:.2f}")

# Prepare data structure
logger.info("Preparing data structure...")

data = {
    'source': 'Odoo HR Attendance',
    'database': database,
    'extracted_at': datetime.now(timezone.utc).isoformat(),
    'attendance': attendance,
    'summary': {
        'total_records': len(attendance),
        'employees_with_attendance': employees_with_attendance,
        'total_worked_hours': total_worked_hours
    }
}

# Save to Data Lake
output_dir = Path("data-lake") / "raw"
output_dir.mkdir(parents=True, exist_ok=True)

timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
output_file = output_dir / f"attendance_{timestamp}.json"

logger.info(f"Saving data to {output_file}...")

with open(output_file, 'w', encoding='utf-8') as f:
    json.dump(data, f, ensure_ascii=False, indent=4)

logger.info("=" * 60)
logger.info("Extraction completed!")
logger.info(f"File: {output_file}")
logger.info("Summary:")
logger.info(f"  - Attendance Records: {len(attendance)}")
logger.info(f"  - Employees with attendance: {employees_with_attendance}")
logger.info(f"  - Total worked hours: {total_worked_hours:.2f}")
logger.info("=" * 60)
