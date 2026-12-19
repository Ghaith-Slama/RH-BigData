"""
Clean and process employee attendance data
"""

import json
import sys
from pathlib import Path
from datetime import datetime, timezone

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from automation.etl_logger import get_etl_logger

# Initialize logger
logger = get_etl_logger('clean_attendance')

logger.info("=" * 60)
logger.info("RH-BigData: Attendance Data Cleaning")
logger.info("=" * 60)

# Find latest attendance file
raw_folder = Path("data-lake/raw")
logger.info("Finding latest raw attendance file...")
files = sorted(raw_folder.glob("attendance_*.json"))

if not files:
    logger.error("No attendance files found!")
    raise SystemExit(1)

latest_file = files[-1]
logger.info(f"Processing: {latest_file.name}")

# Read raw data
logger.info("Reading raw data...")
with open(latest_file, 'r', encoding='utf-8') as f:
    data = json.load(f)

# Clean attendance records
logger.info("Cleaning attendance records...")
attendance_clean = []
for att in data['attendance']:
    employee_info = att.get('employee_id')
    
    attendance_clean.append({
        'attendance_id': att['id'],
        'employee_id': employee_info[0] if employee_info else None,
        'employee_name': employee_info[1] if employee_info else None,
        'check_in': att.get('check_in'),
        'check_out': att.get('check_out'),
        'worked_hours': att.get('worked_hours', 0)
    })

logger.info(f"Cleaned {len(attendance_clean)} attendance records")

# Calculate statistics
logger.info("Calculating statistics...")
employees_with_attendance = len(set([a['employee_id'] for a in attendance_clean if a.get('employee_id')]))
total_worked_hours = sum([a.get('worked_hours', 0) for a in attendance_clean])
completed_attendances = len([a for a in attendance_clean if a.get('check_out')])

# Prepare output
logger.info("Preparing processed data structure...")
result = {
    'source': 'Odoo HR Attendance',
    'processing_date': datetime.now(timezone.utc).isoformat(),
    'attendance': attendance_clean,
    'summary': {
        'total_records': len(attendance_clean),
        'employees_with_attendance': employees_with_attendance,
        'total_worked_hours': round(total_worked_hours, 2),
        'completed_attendances': completed_attendances,
        'incomplete_attendances': len(attendance_clean) - completed_attendances
    }
}

# Save to processed folder
processed_folder = Path("data-lake/processed")
processed_folder.mkdir(parents=True, exist_ok=True)

output_file = processed_folder / "attendance_processed.json"

logger.info(f"Saving to {output_file}...")

with open(output_file, 'w', encoding='utf-8') as f:
    json.dump(result, f, indent=4, ensure_ascii=False)

logger.info("=" * 60)
logger.info("Cleaning completed!")
logger.info(f"Output: {output_file}")
logger.info("Summary:")
logger.info(f"  - Total Records: {result['summary']['total_records']}")
logger.info(f"  - Employees: {result['summary']['employees_with_attendance']}")
logger.info(f"  - Total Worked Hours: {result['summary']['total_worked_hours']:.2f}")
logger.info(f"  - Completed: {result['summary']['completed_attendances']}")
logger.info(f"  - Incomplete: {result['summary']['incomplete_attendances']}")
logger.info("=" * 60)
