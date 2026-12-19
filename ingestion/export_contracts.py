"""
Extract Employee Contracts Data from Odoo
Exports contract information including dates, wage, and status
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
logger = get_etl_logger('export_contracts')

logger.info("=" * 60)
logger.info("RH-BigData: Employee Contracts Extraction")
logger.info("=" * 60)

# Connect to Odoo using centralized configuration
logger.info("Connecting to Odoo...")
try:
    models, database, uid, password = get_odoo_connection()
    logger.info("Connected to Odoo")
except Exception as e:
    logger.error(f"Failed to connect to Odoo: {e}", exc_info=True)
    raise

# Extract Contracts
logger.info("Extracting employee contracts...")
contracts = models.execute_kw(
    database, uid, password,
    'hr.contract',
    'search_read',
    [[]],
    {
        'fields': [
            'id',
            'name',
            'employee_id',
            'job_id',
            'department_id',
            'date_start',
            'date_end',
            'state',
            'wage',
            'resource_calendar_id',
            'contract_type_id'
        ],
        'order': 'employee_id, date_start'
    }
)
logger.info(f"Found {len(contracts)} contracts")

# Calculate statistics
employees_with_contracts = len(set([c['employee_id'][0] for c in contracts if c.get('employee_id')]))
active_contracts = len([c for c in contracts if c.get('state') == 'open'])

logger.info(f"Employees with contracts: {employees_with_contracts}")
logger.info(f"Active contracts: {active_contracts}")

# Prepare data structure
logger.info("Preparing data structure...")

data = {
    'source': 'Odoo HR Contracts',
    'database': database,
    'extracted_at': datetime.now(timezone.utc).isoformat(),
    'contracts': contracts,
    'summary': {
        'total_contracts': len(contracts),
        'employees_with_contracts': employees_with_contracts,
        'active_contracts': active_contracts
    }
}

# Save to Data Lake
output_dir = Path("data-lake") / "raw"
output_dir.mkdir(parents=True, exist_ok=True)

timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
output_file = output_dir / f"contracts_{timestamp}.json"

logger.info(f"Saving data to {output_file}...")

with open(output_file, 'w', encoding='utf-8') as f:
    json.dump(data, f, ensure_ascii=False, indent=4)

logger.info("=" * 60)
logger.info("Extraction completed!")
logger.info(f"File: {output_file}")
logger.info("Summary:")
logger.info(f"  - Total Contracts: {len(contracts)}")
logger.info(f"  - Employees with contracts: {employees_with_contracts}")
logger.info(f"  - Active contracts: {active_contracts}")
logger.info("=" * 60)
