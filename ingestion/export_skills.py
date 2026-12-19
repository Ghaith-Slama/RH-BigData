"""
Extract Employee Skills Data from Odoo
Exports skills, skill types, and employee skill assignments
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
logger = get_etl_logger('export_skills')

logger.info("=" * 60)
logger.info("RH-BigData: Employee Skills Extraction")
logger.info("=" * 60)

# Connect to Odoo using centralized configuration
logger.info("Connecting to Odoo...")
try:
    models, database, uid, password = get_odoo_connection()
    logger.info("Connected to Odoo")
except Exception as e:
    logger.error(f"Failed to connect to Odoo: {e}", exc_info=True)
    raise

# Extract Skill Types
logger.info("Extracting skill types...")
skill_types = models.execute_kw(
    database, uid, password,
    'hr.skill.type',
    'search_read',
    [[]],
    {'fields': ['id', 'name'], 'order': 'id asc'}
)
logger.info(f"Found {len(skill_types)} skill types")

# Extract Skills
logger.info("Extracting skills...")
skills = models.execute_kw(
    database, uid, password,
    'hr.skill',
    'search_read',
    [[]],
    {'fields': ['id', 'name', 'skill_type_id'], 'order': 'id asc'}
)
logger.info(f"Found {len(skills)} skills")

# Extract Employee Skills
logger.info("Extracting employee skills...")
employee_skills = models.execute_kw(
    database, uid, password,
    'hr.employee.skill',
    'search_read',
    [[]],
    {
        'fields': [
            'id',
            'employee_id',
            'skill_id',
            'skill_type_id',
            'skill_level_id'
        ],
        'order': 'employee_id, skill_type_id, skill_id'
    }
)
logger.info(f"Found {len(employee_skills)} employee skill assignments")

# Prepare data structure
logger.info("Preparing data structure...")

data = {
    'source': 'Odoo HR Skills',
    'database': database,
    'extracted_at': datetime.now(timezone.utc).isoformat(),
    'skill_types': skill_types,
    'skills': skills,
    'employee_skills': employee_skills,
    'summary': {
        'total_skill_types': len(skill_types),
        'total_skills': len(skills),
        'total_employee_skills': len(employee_skills)
    }
}

# Save to Data Lake
output_dir = Path("data-lake") / "raw"
output_dir.mkdir(parents=True, exist_ok=True)

timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
output_file = output_dir / f"skills_{timestamp}.json"

logger.info(f"Saving data to {output_file}...")

with open(output_file, 'w', encoding='utf-8') as f:
    json.dump(data, f, ensure_ascii=False, indent=4)

logger.info("=" * 60)
logger.info("Extraction completed!")
logger.info(f"File: {output_file}")
logger.info("Summary:")
logger.info(f"  - Skill Types: {len(skill_types)}")
logger.info(f"  - Skills: {len(skills)}")
logger.info(f"  - Employee Skills: {len(employee_skills)}")
logger.info("=" * 60)
