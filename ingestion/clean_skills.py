"""
Clean and process employee skills data
"""

import json
import sys
from pathlib import Path
from datetime import datetime, timezone

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from automation.etl_logger import get_etl_logger

# Initialize logger
logger = get_etl_logger('clean_skills')

logger.info("=" * 60)
logger.info("RH-BigData: Skills Data Cleaning")
logger.info("=" * 60)

# Find latest skills file
raw_folder = Path("data-lake/raw")
logger.info("Finding latest raw skills file...")
files = sorted(raw_folder.glob("skills_*.json"))

if not files:
    logger.error("No skills files found!")
    raise SystemExit(1)

latest_file = files[-1]
logger.info(f"Processing: {latest_file.name}")

# Read raw data
logger.info("Reading raw data...")
with open(latest_file, 'r', encoding='utf-8') as f:
    data = json.load(f)

# Clean skill types
logger.info("Cleaning skill types...")
skill_types_clean = []
for st in data['skill_types']:
    skill_types_clean.append({
        'skill_type_id': st['id'],
        'skill_type_name': st['name'].strip() if st.get('name') else None
    })

logger.info(f"Cleaned {len(skill_types_clean)} skill types")

# Clean skills
logger.info("Cleaning skills...")
skills_clean = []
for skill in data['skills']:
    skill_type_info = skill.get('skill_type_id')
    skills_clean.append({
        'skill_id': skill['id'],
        'skill_name': skill['name'].strip() if skill.get('name') else None,
        'skill_type_id': skill_type_info[0] if skill_type_info else None,
        'skill_type_name': skill_type_info[1] if skill_type_info else None
    })

logger.info(f"Cleaned {len(skills_clean)} skills")

# Clean employee skills
logger.info("Cleaning employee skills...")
employee_skills_clean = []
for es in data['employee_skills']:
    employee_info = es.get('employee_id')
    skill_info = es.get('skill_id')
    skill_type_info = es.get('skill_type_id')
    level_info = es.get('skill_level_id')
    
    employee_skills_clean.append({
        'id': es['id'],
        'employee_id': employee_info[0] if employee_info else None,
        'employee_name': employee_info[1] if employee_info else None,
        'skill_id': skill_info[0] if skill_info else None,
        'skill_name': skill_info[1] if skill_info else None,
        'skill_type_id': skill_type_info[0] if skill_type_info else None,
        'skill_type_name': skill_type_info[1] if skill_type_info else None,
        'skill_level_id': level_info[0] if level_info else None,
        'skill_level_name': level_info[1] if level_info else None
    })

logger.info(f"Cleaned {len(employee_skills_clean)} employee skill assignments")

# Prepare output
logger.info("Preparing processed data structure...")
result = {
    'source': 'Odoo HR Skills',
    'processing_date': datetime.now(timezone.utc).isoformat(),
    'skill_types': skill_types_clean,
    'skills': skills_clean,
    'employee_skills': employee_skills_clean,
    'summary': {
        'total_skill_types': len(skill_types_clean),
        'total_skills': len(skills_clean),
        'total_employee_skills': len(employee_skills_clean),
        'employees_with_skills': len(set([es['employee_id'] for es in employee_skills_clean if es.get('employee_id')]))
    }
}

# Save to processed folder
processed_folder = Path("data-lake/processed")
processed_folder.mkdir(parents=True, exist_ok=True)

output_file = processed_folder / "skills_processed.json"

logger.info(f"Saving to {output_file}...")

with open(output_file, 'w', encoding='utf-8') as f:
    json.dump(result, f, indent=4, ensure_ascii=False)

logger.info("=" * 60)
logger.info("Cleaning completed!")
logger.info(f"Output: {output_file}")
logger.info("Summary:")
logger.info(f"  - Skill Types: {result['summary']['total_skill_types']}")
logger.info(f"  - Skills: {result['summary']['total_skills']}")
logger.info(f"  - Employee Skills: {result['summary']['total_employee_skills']}")
logger.info(f"  - Employees with skills: {result['summary']['employees_with_skills']}")
logger.info("=" * 60)
