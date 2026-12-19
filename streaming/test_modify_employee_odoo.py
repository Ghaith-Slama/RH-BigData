"""
Test script to modify an employee in Odoo and trigger a change event
"""

import sys
from pathlib import Path
from datetime import datetime

sys.path.insert(0, str(Path(__file__).parent.parent))

from ingestion.odoo_connection import get_odoo_connection
from automation.etl_logger import get_etl_logger

logger = get_etl_logger('test_modify_employee')

logger.info("=" * 80)
logger.info("ODOO EMPLOYEE MODIFICATION TEST")
logger.info("=" * 80)

try:
    # Connect to Odoo
    models, database, uid, password = get_odoo_connection()
    logger.info(f"✓ Connected to Odoo (UID: {uid})")
    
    # Find employee ID 28 (from your SCD Type 2 test)
    test_employee_id = 28
    
    logger.info(f"\nFetching employee ID {test_employee_id}...")
    
    employee = models.execute_kw(
        database, uid, password,
        'hr.employee', 'search_read',
        [[('id', '=', test_employee_id)]],
        {'fields': ['id', 'name', 'job_title', 'write_date']}
    )
    
    if not employee:
        logger.error(f"Employee ID {test_employee_id} not found")
        sys.exit(1)
    
    employee = employee[0]
    
    logger.info(f"✓ Found employee:")
    logger.info(f"  ID: {employee['id']}")
    logger.info(f"  Name: {employee['name']}")
    logger.info(f"  Current Job: {employee['job_title']}")
    logger.info(f"  Last Modified: {employee['write_date']}")
    
    # Modify job title to trigger event
    new_job_title = f"TEST_KAFKA_EVENT_{datetime.now().strftime('%H%M%S')}"
    
    logger.info(f"\nModifying job_title to: {new_job_title}")
    
    models.execute_kw(
        database, uid, password,
        'hr.employee', 'write',
        [[test_employee_id], {'job_title': new_job_title}]
    )
    
    logger.info("✓ Employee modified successfully")
    
    # Verify modification
    updated_employee = models.execute_kw(
        database, uid, password,
        'hr.employee', 'search_read',
        [[('id', '=', test_employee_id)]],
        {'fields': ['id', 'name', 'job_title', 'write_date']}
    )[0]
    
    logger.info(f"\n✓ Verification:")
    logger.info(f"  New Job: {updated_employee['job_title']}")
    logger.info(f"  New write_date: {updated_employee['write_date']}")
    logger.info("=" * 80)
    logger.info("✓ TEST COMPLETE - Employee modified")
    logger.info("\nNext step: Run poll mode to detect this change:")
    logger.info("  .venv\\Scripts\\python.exe streaming/odoo_kafka_producer.py poll")
    logger.info("=" * 80)

except Exception as e:
    logger.error(f"Test failed: {e}", exc_info=True)
    sys.exit(1)
