"""
Clean and process employee contracts data
"""

import json
import sys
from pathlib import Path
from datetime import datetime, timezone

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from automation.etl_logger import get_etl_logger

# Initialize logger
logger = get_etl_logger('clean_contracts')

logger.info("=" * 60)
logger.info("RH-BigData: Contracts Data Cleaning")
logger.info("=" * 60)

# Find latest contracts file
raw_folder = Path("data-lake/raw")
logger.info("Finding latest raw contracts file...")
files = sorted(raw_folder.glob("contracts_*.json"))

if not files:
    logger.error("No contracts files found!")
    raise SystemExit(1)

latest_file = files[-1]
logger.info(f"Processing: {latest_file.name}")

# Read raw data
logger.info("Reading raw data...")
with open(latest_file, 'r', encoding='utf-8') as f:
    data = json.load(f)

# Clean contracts
logger.info("Cleaning contracts...")
contracts_clean = []
for contract in data['contracts']:
    employee_info = contract.get('employee_id')
    job_info = contract.get('job_id')
    dept_info = contract.get('department_id')
    calendar_info = contract.get('resource_calendar_id')
    contract_type_info = contract.get('contract_type_id')
    
    contracts_clean.append({
        'contract_id': contract['id'],
        'contract_reference': contract.get('name', '').strip() if contract.get('name') else None,
        'employee_id': employee_info[0] if employee_info else None,
        'employee_name': employee_info[1] if employee_info else None,
        'job_id': job_info[0] if job_info else None,
        'job_name': job_info[1] if job_info else None,
        'department_id': dept_info[0] if dept_info else None,
        'department_name': dept_info[1] if dept_info else None,
        'date_start': contract.get('date_start'),
        'date_end': contract.get('date_end'),
        'state': contract.get('state'),
        'wage': contract.get('wage', 0),
        'calendar_id': calendar_info[0] if calendar_info else None,
        'calendar_name': calendar_info[1] if calendar_info else None,
        'contract_type_id': contract_type_info[0] if contract_type_info else None,
        'contract_type_name': contract_type_info[1] if contract_type_info else None
    })

logger.info(f"Cleaned {len(contracts_clean)} contracts")

# Calculate statistics
logger.info("Calculating statistics...")
employees_with_contracts = len(set([c['employee_id'] for c in contracts_clean if c.get('employee_id')]))
active_contracts = len([c for c in contracts_clean if c.get('state') == 'open'])
total_wage = sum([c.get('wage', 0) for c in contracts_clean if c.get('state') == 'open'])

# Prepare output
logger.info("Preparing processed data structure...")
result = {
    'source': 'Odoo HR Contracts',
    'processing_date': datetime.now(timezone.utc).isoformat(),
    'contracts': contracts_clean,
    'summary': {
        'total_contracts': len(contracts_clean),
        'employees_with_contracts': employees_with_contracts,
        'active_contracts': active_contracts,
        'total_active_wage': round(total_wage, 2)
    }
}

# Save to processed folder
processed_folder = Path("data-lake/processed")
processed_folder.mkdir(parents=True, exist_ok=True)

output_file = processed_folder / "contracts_processed.json"

logger.info(f"Saving to {output_file}...")

with open(output_file, 'w', encoding='utf-8') as f:
    json.dump(result, f, indent=4, ensure_ascii=False)

logger.info("=" * 60)
logger.info("Cleaning completed!")
logger.info(f"Output: {output_file}")
logger.info("Summary:")
logger.info(f"  - Total Contracts: {result['summary']['total_contracts']}")
logger.info(f"  - Employees with contracts: {result['summary']['employees_with_contracts']}")
logger.info(f"  - Active contracts: {result['summary']['active_contracts']}")
logger.info(f"  - Total active wage: {result['summary']['total_active_wage']:.2f}")
logger.info("=" * 60)
