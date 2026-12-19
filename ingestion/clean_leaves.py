"""
Clean and process employee leaves/absences data
"""

import json
import sys
from pathlib import Path
from datetime import datetime, timezone

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from automation.etl_logger import get_etl_logger

# Initialize logger
logger = get_etl_logger('clean_leaves')

logger.info("=" * 60)
logger.info("RH-BigData: Leaves Data Cleaning")
logger.info("=" * 60)

# Find latest leaves file
raw_folder = Path("data-lake/raw")
logger.info("Finding latest raw leaves file...")
files = sorted(raw_folder.glob("leaves_*.json"))

if not files:
    logger.error("No leaves files found!")
    raise SystemExit(1)

latest_file = files[-1]
logger.info(f"Processing: {latest_file.name}")

# Read raw data
logger.info("Reading raw data...")
with open(latest_file, 'r', encoding='utf-8') as f:
    data = json.load(f)

# Clean leave types
logger.info("Cleaning leave types...")
leave_types_clean = []
for lt in data['leave_types']:
    leave_types_clean.append({
        'leave_type_id': lt['id'],
        'leave_type_name': lt['name'].strip() if lt.get('name') else None,
        'request_unit': lt.get('request_unit')
    })

logger.info(f"Cleaned {len(leave_types_clean)} leave types")

# Clean leave requests
logger.info("Cleaning leave requests...")
leaves_clean = []
for leave in data['leaves']:
    employee_info = leave.get('employee_id')
    leave_type_info = leave.get('holiday_status_id')
    
    leaves_clean.append({
        'leave_id': leave['id'],
        'employee_id': employee_info[0] if employee_info else None,
        'employee_name': employee_info[1] if employee_info else None,
        'leave_type_id': leave_type_info[0] if leave_type_info else None,
        'leave_type_name': leave_type_info[1] if leave_type_info else None,
        'description': leave.get('name', '').strip() if leave.get('name') else None,
        'state': leave.get('state'),
        'date_from': leave.get('date_from') or leave.get('request_date_from'),
        'date_to': leave.get('date_to') or leave.get('request_date_to'),
        'number_of_days': leave.get('number_of_days', 0)
    })

logger.info(f"Cleaned {len(leaves_clean)} leave requests")

# Clean leave allocations
logger.info("Cleaning leave allocations...")
allocations_clean = []
for alloc in data['allocations']:
    employee_info = alloc.get('employee_id')
    leave_type_info = alloc.get('holiday_status_id')
    
    allocations_clean.append({
        'allocation_id': alloc['id'],
        'employee_id': employee_info[0] if employee_info else None,
        'employee_name': employee_info[1] if employee_info else None,
        'leave_type_id': leave_type_info[0] if leave_type_info else None,
        'leave_type_name': leave_type_info[1] if leave_type_info else None,
        'description': alloc.get('name', '').strip() if alloc.get('name') else None,
        'state': alloc.get('state'),
        'date_from': alloc.get('date_from'),
        'date_to': alloc.get('date_to'),
        'number_of_days': alloc.get('number_of_days', 0),
        'allocation_type': alloc.get('allocation_type')
    })

logger.info(f"Cleaned {len(allocations_clean)} leave allocations")

# Prepare output
logger.info("Preparing processed data structure...")
result = {
    'source': 'Odoo HR Leaves',
    'processing_date': datetime.now(timezone.utc).isoformat(),
    'leave_types': leave_types_clean,
    'leaves': leaves_clean,
    'allocations': allocations_clean,
    'summary': {
        'total_leave_types': len(leave_types_clean),
        'total_leaves': len(leaves_clean),
        'total_allocations': len(allocations_clean),
        'employees_with_leaves': len(set([l['employee_id'] for l in leaves_clean if l.get('employee_id')])),
        'employees_with_allocations': len(set([a['employee_id'] for a in allocations_clean if a.get('employee_id')]))
    }
}

# Save to processed folder
processed_folder = Path("data-lake/processed")
processed_folder.mkdir(parents=True, exist_ok=True)

output_file = processed_folder / "leaves_processed.json"

logger.info(f"Saving to {output_file}...")

with open(output_file, 'w', encoding='utf-8') as f:
    json.dump(result, f, indent=4, ensure_ascii=False)

logger.info("=" * 60)
logger.info("Cleaning completed!")
logger.info(f"Output: {output_file}")
logger.info("Summary:")
logger.info(f"  - Leave Types: {result['summary']['total_leave_types']}")
logger.info(f"  - Leave Requests: {result['summary']['total_leaves']}")
logger.info(f"  - Leave Allocations: {result['summary']['total_allocations']}")
logger.info(f"  - Employees with leaves: {result['summary']['employees_with_leaves']}")
logger.info(f"  - Employees with allocations: {result['summary']['employees_with_allocations']}")
logger.info("=" * 60)
