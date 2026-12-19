"""
Data Warehouse Validation Script
Verifies data integrity and completeness in the warehouse
"""

import sys
import psycopg2
from pathlib import Path
from tabulate import tabulate

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from warehouse.db_connection import get_db_connection
from automation.etl_logger import get_etl_logger

# Initialize logger
logger = get_etl_logger('validate_warehouse')


def validate_warehouse():
    """Run validation checks on the data warehouse"""
    
    conn = None
    cursor = None
    
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        
        logger.info("RH-BigData: Data Warehouse Validation")
        logger.info("=" * 60)
        
        validation_results = []
        
        # 1. Check table existence
        logger.info("1. Checking table existence...")
        cursor.execute("""
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'public'
            ORDER BY table_name;
        """)
        
        tables = [row[0] for row in cursor.fetchall()]
        expected_tables = ['dim_departments', 'dim_employees', 'dim_jobs', 
                          'fact_employees', 'etl_metadata']
        
        missing_tables = set(expected_tables) - set(tables)
        
        if missing_tables:
            print(f"   [FAIL] Missing tables: {missing_tables}")
            validation_results.append(("Table Existence", "FAILED", f"Missing: {missing_tables}"))
        else:
            print(f"   [OK] All required tables exist ({len(expected_tables)} tables)")
            validation_results.append(("Table Existence", "PASSED", f"{len(expected_tables)} tables"))
        
        # 2. Check record counts
        print("\n2. Checking record counts...")
        
        # Departments
        cursor.execute("SELECT COUNT(*) FROM dim_departments WHERE is_current = TRUE;")
        dept_count = cursor.fetchone()[0]
        print(f"   - Active departments: {dept_count}")
        
        # Jobs
        cursor.execute("SELECT COUNT(*) FROM dim_jobs;")
        job_count = cursor.fetchone()[0]
        print(f"   - Job titles: {job_count}")
        
        # Employees
        cursor.execute("SELECT COUNT(*) FROM dim_employees WHERE is_current = TRUE;")
        emp_count = cursor.fetchone()[0]
        print(f"   - Active employees: {emp_count}")
        
        # Facts
        cursor.execute("SELECT COUNT(*) FROM fact_employees;")
        fact_count = cursor.fetchone()[0]
        print(f"   - Employee facts: {fact_count}")
        
        if emp_count > 0:
            validation_results.append(("Record Counts", "PASSED", f"{emp_count} employees"))
        else:
            validation_results.append(("Record Counts", "FAILED", "No employees found"))
        
        # 3. Check referential integrity
        print("\n3. Checking referential integrity...")
        
        # Employees without departments
        cursor.execute("""
            SELECT COUNT(*) 
            FROM dim_employees e
            WHERE e.is_current = TRUE
            AND e.department_key IS NOT NULL
            AND NOT EXISTS (
                SELECT 1 FROM dim_departments d 
                WHERE d.department_key = e.department_key
            );
        """)
        orphan_depts = cursor.fetchone()[0]
        
        # Employees without jobs
        cursor.execute("""
            SELECT COUNT(*) 
            FROM dim_employees e
            WHERE e.is_current = TRUE
            AND e.job_key IS NOT NULL
            AND NOT EXISTS (
                SELECT 1 FROM dim_jobs j 
                WHERE j.job_key = e.job_key
            );
        """)
        orphan_jobs = cursor.fetchone()[0]
        
        if orphan_depts == 0 and orphan_jobs == 0:
            print("   [OK] All foreign key references are valid")
            validation_results.append(("Referential Integrity", "PASSED", "No orphaned records"))
        else:
            print(f"   [FAIL] Found orphaned records: Depts={orphan_depts}, Jobs={orphan_jobs}")
            validation_results.append(("Referential Integrity", "FAILED", f"Orphaned: {orphan_depts + orphan_jobs}"))
        
        # 4. Check for duplicates
        print("\n4. Checking for duplicate active records...")
        
        cursor.execute("""
            SELECT employee_id, COUNT(*) as count
            FROM dim_employees
            WHERE is_current = TRUE
            GROUP BY employee_id
            HAVING COUNT(*) > 1;
        """)
        
        duplicates = cursor.fetchall()
        
        if duplicates:
            print(f"   [FAIL] Found {len(duplicates)} employees with duplicate active records")
            validation_results.append(("Duplicate Check", "FAILED", f"{len(duplicates)} duplicates"))
        else:
            print("   [OK] No duplicate active records found")
            validation_results.append(("Duplicate Check", "PASSED", "No duplicates"))
        
        # 5. Data quality checks
        print("\n5. Checking data quality...")
        
        # Employees with missing names
        cursor.execute("""
            SELECT COUNT(*) 
            FROM dim_employees 
            WHERE is_current = TRUE 
            AND (employee_name IS NULL OR employee_name = '');
        """)
        missing_names = cursor.fetchone()[0]
        
        if missing_names > 0:
            print(f"   [WARNING]  Found {missing_names} employees with missing names")
            validation_results.append(("Data Quality", "WARNING", f"{missing_names} missing names"))
        else:
            print("   [OK] All employees have valid names")
            validation_results.append(("Data Quality", "PASSED", "All names valid"))
        
        # 6. ETL execution history
        print("\n6. Checking ETL execution history...")
        
        cursor.execute("""
            SELECT 
                etl_process,
                status,
                records_processed,
                records_inserted,
                started_at,
                completed_at
            FROM etl_metadata
            ORDER BY started_at DESC
            LIMIT 5;
        """)
        
        etl_runs = cursor.fetchall()
        
        if etl_runs:
            print(f"   [OK] Found {len(etl_runs)} recent ETL runs")
            validation_results.append(("ETL History", "PASSED", f"{len(etl_runs)} runs logged"))
            
            print("\n   Recent ETL Executions:")
            for run in etl_runs:
                status_icon = "[OK]" if run[1] == "SUCCESS" else "[FAIL]"
                print(f"   {status_icon} {run[0]}: {run[1]} - {run[2]} records - {run[4]}")
        else:
            print("   [WARNING]  No ETL execution history found")
            validation_results.append(("ETL History", "WARNING", "No history"))
        
        # 7. Sample data verification
        print("\n7. Sample employee records...")
        
        cursor.execute("""
            SELECT 
                e.employee_id,
                e.employee_name,
                d.department_name,
                j.job_title
            FROM dim_employees e
            LEFT JOIN dim_departments d ON e.department_key = d.department_key
            LEFT JOIN dim_jobs j ON e.job_key = j.job_key
            WHERE e.is_current = TRUE
            ORDER BY e.employee_id
            LIMIT 5;
        """)
        
        sample_employees = cursor.fetchall()
        
        if sample_employees:
            print("\n   Sample Records:")
            headers = ["ID", "Name", "Department", "Job Title"]
            print(tabulate(sample_employees, headers=headers, tablefmt="grid"))
        
        # 8. Department statistics
        print("\n8. Department distribution...")
        
        cursor.execute("""
            SELECT 
                d.department_name,
                COUNT(e.employee_key) as employee_count
            FROM dim_departments d
            LEFT JOIN dim_employees e ON d.department_key = e.department_key 
                AND e.is_current = TRUE
            WHERE d.is_current = TRUE
            GROUP BY d.department_name
            ORDER BY employee_count DESC;
        """)
        
        dept_stats = cursor.fetchall()
        
        if dept_stats:
            print("\n   Department Statistics:")
            headers = ["Department", "Employees"]
            print(tabulate(dept_stats, headers=headers, tablefmt="grid"))
        
        # Summary
        print("\n" + "=" * 60)
        print("VALIDATION SUMMARY")
        print("=" * 60)
        
        summary_headers = ["Check", "Status", "Details"]
        print(tabulate(validation_results, headers=summary_headers, tablefmt="grid"))
        
        # Overall status
        failed_checks = sum(1 for r in validation_results if r[1] == "FAILED")
        warning_checks = sum(1 for r in validation_results if r[1] == "WARNING")
        passed_checks = sum(1 for r in validation_results if r[1] == "PASSED")
        
        print(f"\nTotal Checks: {len(validation_results)}")
        print(f"[OK] Passed: {passed_checks}")
        print(f"[WARNING]  Warnings: {warning_checks}")
        print(f"[FAIL] Failed: {failed_checks}")
        
        if failed_checks == 0:
            print("\n[OK] Data Warehouse validation completed successfully!")
            return True
        else:
            print("\n[FAIL] Data Warehouse validation found issues!")
            return False
    
    except Exception as e:
        print(f"\n[FAIL] Validation error: {e}")
        return False
    
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()


if __name__ == "__main__":
    validate_warehouse()
