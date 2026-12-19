"""
ETL Process: Load Employee Data from Data Lake to Data Warehouse
Reads processed employee JSON and loads into dimensional model
"""

import json
import sys
import psycopg2
from pathlib import Path
from datetime import datetime, date

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from warehouse.db_connection import get_db_connection
from automation.etl_logger import get_etl_logger

# Initialize logger
logger = get_etl_logger('load_employees')


class EmployeeETL:
    """ETL process for loading employee data into the warehouse"""
    
    def __init__(self):
        self.conn = None
        self.cursor = None
        self.etl_id = None
        self.stats = {
            'departments_inserted': 0,
            'departments_updated': 0,
            'jobs_inserted': 0,
            'jobs_updated': 0,
            'employees_inserted': 0,
            'employees_updated': 0,
            'facts_inserted': 0,
            'facts_updated': 0,
            'records_skipped': 0,
            'errors': []
        }
    
    def connect(self):
        """Establish database connection"""
        self.conn = get_db_connection()
        self.cursor = self.conn.cursor()
    
    def start_etl_logging(self, source_file, total_records):
        """Log ETL process start"""
        self.cursor.execute("""
            INSERT INTO etl_metadata 
            (etl_process, source_file, records_processed, status)
            VALUES (%s, %s, %s, %s)
            RETURNING etl_id;
        """, ('load_employees', source_file, total_records, 'RUNNING'))
        
        self.etl_id = self.cursor.fetchone()[0]
        self.conn.commit()
    
    def finish_etl_logging(self, status='SUCCESS', error_message=None):
        """Log ETL process completion"""
        self.cursor.execute("""
            UPDATE etl_metadata
            SET status = %s,
                records_inserted = %s,
                records_updated = %s,
                records_skipped = %s,
                error_message = %s,
                completed_at = CURRENT_TIMESTAMP
            WHERE etl_id = %s;
        """, (
            status,
            self.stats['employees_inserted'],
            self.stats['employees_updated'],
            self.stats['records_skipped'],
            error_message,
            self.etl_id
        ))
        self.conn.commit()
    
    def load_department(self, dept_id, dept_name):
        """
        Load department into dimension table
        Returns department_key
        """
        if not dept_id or not dept_name:
            return None
        
        # Parse department hierarchy
        dept_path = dept_name
        dept_parts = dept_name.split(' / ')
        dept_level = len(dept_parts)
        parent_dept = ' / '.join(dept_parts[:-1]) if dept_level > 1 else None
        
        # Check if department already exists (current version)
        self.cursor.execute("""
            SELECT department_key 
            FROM dim_departments 
            WHERE department_id = %s AND is_current = TRUE;
        """, (dept_id,))
        
        result = self.cursor.fetchone()
        
        if result:
            # Department exists, check if update needed
            department_key = result[0]
            
            self.cursor.execute("""
                SELECT department_name, department_path 
                FROM dim_departments 
                WHERE department_key = %s;
            """, (department_key,))
            
            current_data = self.cursor.fetchone()
            
            if current_data and (current_data[0] != dept_name or current_data[1] != dept_path):
                # Department changed - implement SCD Type 2
                # Close old record
                self.cursor.execute("""
                    UPDATE dim_departments
                    SET is_current = FALSE,
                        valid_to = CURRENT_TIMESTAMP,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE department_key = %s;
                """, (department_key,))
                
                # Insert new record
                self.cursor.execute("""
                    INSERT INTO dim_departments 
                    (department_id, department_name, department_path, 
                     department_level, parent_department)
                    VALUES (%s, %s, %s, %s, %s)
                    RETURNING department_key;
                """, (dept_id, dept_name, dept_path, dept_level, parent_dept))
                
                department_key = self.cursor.fetchone()[0]
                self.stats['departments_updated'] += 1
            
            return department_key
        else:
            # Insert new department
            self.cursor.execute("""
                INSERT INTO dim_departments 
                (department_id, department_name, department_path, 
                 department_level, parent_department)
                VALUES (%s, %s, %s, %s, %s)
                RETURNING department_key;
            """, (dept_id, dept_name, dept_path, dept_level, parent_dept))
            
            department_key = self.cursor.fetchone()[0]
            self.stats['departments_inserted'] += 1
            return department_key
    
    def load_job(self, job_title):
        """
        Load job title into dimension table
        Returns job_key
        """
        if not job_title:
            return None
        
        # Check if job exists
        self.cursor.execute("""
            SELECT job_key 
            FROM dim_jobs 
            WHERE job_title = %s;
        """, (job_title,))
        
        result = self.cursor.fetchone()
        
        if result:
            return result[0]
        else:
            # Insert new job
            # Categorize jobs (simple categorization)
            job_category = self._categorize_job(job_title)
            
            self.cursor.execute("""
                INSERT INTO dim_jobs (job_title, job_category)
                VALUES (%s, %s)
                RETURNING job_key;
            """, (job_title, job_category))
            
            job_key = self.cursor.fetchone()[0]
            self.stats['jobs_inserted'] += 1
            return job_key
    
    def _categorize_job(self, job_title):
        """Simple job categorization based on title"""
        title_lower = job_title.lower()
        
        if 'manager' in title_lower or 'ceo' in title_lower or 'executive' in title_lower:
            return 'Management'
        elif 'developer' in title_lower or 'engineer' in title_lower:
            return 'Development'
        elif 'consultant' in title_lower:
            return 'Consulting'
        elif 'marketing' in title_lower or 'sales' in title_lower:
            return 'Sales & Marketing'
        elif 'leader' in title_lower:
            return 'Leadership'
        else:
            return 'Other'
    
    def load_employee(self, employee_data):
        """
        Load employee into dimension table with Type 2 SCD
        Returns employee_key
        """
        emp_id = employee_data.get('id')
        emp_name = employee_data.get('name')
        dept_id = employee_data.get('department_id')
        dept_name = employee_data.get('department_name')
        job_title = employee_data.get('job_title')
        
        if not emp_id or not emp_name:
            self.stats['records_skipped'] += 1
            return None
        
        # Load related dimensions
        department_key = self.load_department(dept_id, dept_name)
        job_key = self.load_job(job_title)
        
        # Check if employee exists (current version)
        self.cursor.execute("""
            SELECT employee_key, department_key, job_key
            FROM dim_employees 
            WHERE employee_id = %s AND is_current = TRUE;
        """, (emp_id,))
        
        result = self.cursor.fetchone()
        
        if result:
            employee_key, current_dept_key, current_job_key = result
            
            # Check if employee data changed (department or job)
            if current_dept_key != department_key or current_job_key != job_key:
                # Employee changed - implement SCD Type 2
                # Close old record
                self.cursor.execute("""
                    UPDATE dim_employees
                    SET is_current = FALSE,
                        valid_to = CURRENT_TIMESTAMP,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE employee_key = %s;
                """, (employee_key,))
                
                # Insert new record
                self.cursor.execute("""
                    INSERT INTO dim_employees 
                    (employee_id, employee_name, department_key, job_key)
                    VALUES (%s, %s, %s, %s)
                    RETURNING employee_key;
                """, (emp_id, emp_name, department_key, job_key))
                
                employee_key = self.cursor.fetchone()[0]
                self.stats['employees_updated'] += 1
            
            return employee_key
        else:
            # Insert new employee
            self.cursor.execute("""
                INSERT INTO dim_employees 
                (employee_id, employee_name, department_key, job_key)
                VALUES (%s, %s, %s, %s)
                RETURNING employee_key;
            """, (emp_id, emp_name, department_key, job_key))
            
            employee_key = self.cursor.fetchone()[0]
            self.stats['employees_inserted'] += 1
            return employee_key
    
    def load_fact(self, employee_key, department_key, job_key, snapshot_date):
        """Load employee fact record"""
        if not employee_key:
            return
        
        # Check if fact already exists for this date
        self.cursor.execute("""
            SELECT fact_key 
            FROM fact_employees 
            WHERE employee_key = %s AND snapshot_date = %s;
        """, (employee_key, snapshot_date))
        
        result = self.cursor.fetchone()
        
        if result:
            # Update existing fact
            self.cursor.execute("""
                UPDATE fact_employees
                SET department_key = %s,
                    job_key = %s,
                    is_active = TRUE
                WHERE fact_key = %s;
            """, (department_key, job_key, result[0]))
            
            self.stats['facts_updated'] += 1
        else:
            # Insert new fact
            self.cursor.execute("""
                INSERT INTO fact_employees 
                (employee_key, department_key, job_key, snapshot_date, is_active)
                VALUES (%s, %s, %s, %s, %s);
            """, (employee_key, department_key, job_key, snapshot_date, True))
            
            self.stats['facts_inserted'] += 1
    
    def load_from_json(self, json_file_path):
        """Main ETL process - load data from JSON file"""
        try:
            # Read JSON file
            logger.info(f"Reading data from: {json_file_path}")
            with open(json_file_path, 'r', encoding='utf-8') as file:
                data = json.load(file)
            
            employees = data.get('employees', [])
            total_records = len(employees)
            
            logger.info(f"Found {total_records} employees to process")
            logger.info("-" * 60)
            
            # Connect to database
            self.connect()
            
            # Start ETL logging
            self.start_etl_logging(str(json_file_path), total_records)
            
            # Process each employee
            snapshot_date = date.today()
            
            for i, employee in enumerate(employees, 1):
                try:
                    # Load employee (which also loads dimensions)
                    employee_key = self.load_employee(employee)
                    
                    if employee_key:
                        # Get dimension keys for fact table
                        self.cursor.execute("""
                            SELECT department_key, job_key
                            FROM dim_employees
                            WHERE employee_key = %s;
                        """, (employee_key,))
                        
                        dept_key, job_key = self.cursor.fetchone()
                        
                        # Load fact
                        self.load_fact(employee_key, dept_key, job_key, snapshot_date)
                    
                    if i % 5 == 0:
                        logger.info(f"Processed {i}/{total_records} employees...")
                
                except Exception as e:
                    error_msg = f"Error processing employee {employee.get('id', 'unknown')}: {e}"
                    self.stats['errors'].append(error_msg)
                    self.stats['records_skipped'] += 1
                    logger.warning(error_msg)
                    continue
            
            # Commit all changes
            self.conn.commit()
            
            # Finish ETL logging
            self.finish_etl_logging(status='SUCCESS')
            
            return True
        
        except Exception as e:
            if self.conn:
                self.conn.rollback()
            if self.etl_id:
                self.finish_etl_logging(status='FAILED', error_message=str(e))
            logger.error(f"ETL process failed: {e}", exc_info=True)
            return False
        
        finally:
            if self.cursor:
                self.cursor.close()
            if self.conn:
                self.conn.close()
    
    def print_summary(self):
        """Print ETL execution summary"""
        logger.info("=" * 60)
        logger.info("ETL EXECUTION SUMMARY")
        logger.info("=" * 60)
        logger.info(f"Departments inserted: {self.stats['departments_inserted']}")
        logger.info(f"Departments updated:  {self.stats['departments_updated']}")
        logger.info(f"Jobs inserted:        {self.stats['jobs_inserted']}")
        logger.info(f"Jobs updated:         {self.stats['jobs_updated']}")
        logger.info(f"Employees inserted:   {self.stats['employees_inserted']}")
        logger.info(f"Employees updated:    {self.stats['employees_updated']}")
        logger.info(f"Facts inserted:       {self.stats['facts_inserted']}")
        logger.info(f"Facts updated:        {self.stats['facts_updated']}")
        logger.info(f"Records skipped:      {self.stats['records_skipped']}")
        
        if self.stats['errors']:
            logger.warning(f"Errors encountered: {len(self.stats['errors'])}")
            for error in self.stats['errors'][:5]:
                logger.warning(f"   - {error}")



def main():
    """Main execution"""
    logger.info("RH-BigData: Employee Data Warehouse ETL")
    logger.info("=" * 60)

    # Locate processed employee data
    processed_file = Path("data-lake/processed/employees_processed.json")

    if not processed_file.exists():
        logger.error(f"File not found: {processed_file}")
        raise SystemExit(1)

    # Run ETL
    etl = EmployeeETL()
    success = etl.load_from_json(processed_file)

    if success:
        etl.print_summary()
        logger.info("ETL process completed successfully!")
        return

    logger.error("ETL process failed!")
    raise SystemExit(1)


if __name__ == "__main__":
    main()
