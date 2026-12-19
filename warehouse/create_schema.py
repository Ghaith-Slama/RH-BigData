"""
Data Warehouse Schema Creation
Creates dimension and fact tables for HR analytics
"""

import psycopg2
from db_connection import get_db_connection


def create_warehouse_schema():
    """
    Create the data warehouse schema with dimensional model:
    - dim_employees: Employee dimension (Type 2 SCD for historical tracking)
    - dim_departments: Department dimension
    - dim_jobs: Job title dimension
    - fact_employees: Current employee snapshot fact table
    """
    
    conn = None
    cursor = None
    
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        
        print("Creating Data Warehouse schema...")
        print("-" * 60)
        
        # 1. Department Dimension Table
        print("Creating dim_departments table...")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dim_departments (
                department_key SERIAL PRIMARY KEY,
                department_id INTEGER NOT NULL,
                department_name VARCHAR(255) NOT NULL,
                department_path VARCHAR(500),
                department_level INTEGER,
                parent_department VARCHAR(255),
                is_current BOOLEAN DEFAULT TRUE,
                valid_from TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                valid_to TIMESTAMP DEFAULT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(department_id, is_current)
            );
        """)
        
        # Create index for better query performance
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_departments_id 
            ON dim_departments(department_id);
        """)
        
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_departments_current 
            ON dim_departments(is_current);
        """)
        
        # 2. Job Title Dimension Table
        print("Creating dim_jobs table...")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dim_jobs (
                job_key SERIAL PRIMARY KEY,
                job_title VARCHAR(255) NOT NULL UNIQUE,
                job_category VARCHAR(100),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        
        # 3. Employee Dimension Table (Type 2 SCD)
        print("Creating dim_employees table...")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dim_employees (
                employee_key SERIAL PRIMARY KEY,
                employee_id INTEGER NOT NULL,
                employee_name VARCHAR(255) NOT NULL,
                department_key INTEGER REFERENCES dim_departments(department_key),
                job_key INTEGER REFERENCES dim_jobs(job_key),
                is_current BOOLEAN DEFAULT TRUE,
                valid_from TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                valid_to TIMESTAMP DEFAULT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        
        # Create indexes
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_employees_id 
            ON dim_employees(employee_id);
        """)
        
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_employees_current 
            ON dim_employees(is_current);
        """)
        
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_employees_dept 
            ON dim_employees(department_key);
        """)
        
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_employees_job 
            ON dim_employees(job_key);
        """)
        
        # 4. Employee Fact Table (Current Snapshot)
        print("Creating fact_employees table...")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS fact_employees (
                fact_key SERIAL PRIMARY KEY,
                employee_key INTEGER REFERENCES dim_employees(employee_key),
                department_key INTEGER REFERENCES dim_departments(department_key),
                job_key INTEGER REFERENCES dim_jobs(job_key),
                snapshot_date DATE NOT NULL,
                is_active BOOLEAN DEFAULT TRUE,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(employee_key, snapshot_date)
            );
        """)
        
        # Create indexes for fact table
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_fact_snapshot 
            ON fact_employees(snapshot_date);
        """)
        
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_fact_employee 
            ON fact_employees(employee_key);
        """)
        
        # 5. ETL Metadata Table (Track ETL runs)
        print("Creating etl_metadata table...")
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS etl_metadata (
                etl_id SERIAL PRIMARY KEY,
                etl_process VARCHAR(100) NOT NULL,
                source_file VARCHAR(500),
                records_processed INTEGER,
                records_inserted INTEGER,
                records_updated INTEGER,
                records_skipped INTEGER,
                status VARCHAR(50),
                error_message TEXT,
                started_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                completed_at TIMESTAMP
            );
        """)
        
        conn.commit()
        
        print("\n✅ Schema created successfully!")
        print("\nCreated tables:")
        print("  - dim_departments (Department dimension)")
        print("  - dim_jobs (Job title dimension)")
        print("  - dim_employees (Employee dimension with SCD Type 2)")
        print("  - fact_employees (Employee snapshot fact table)")
        print("  - etl_metadata (ETL tracking)")
        
        # Verify tables
        cursor.execute("""
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'public'
            ORDER BY table_name;
        """)
        
        tables = cursor.fetchall()
        print(f"\nTotal tables in warehouse: {len(tables)}")
        
        return True
        
    except psycopg2.Error as e:
        if conn:
            conn.rollback()
        print(f"❌ Database error: {e}")
        return False
    
    except Exception as e:
        if conn:
            conn.rollback()
        print(f"❌ Error: {e}")
        return False
    
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()


if __name__ == "__main__":
    print("RH-BigData: Data Warehouse Schema Creation")
    print("=" * 60)
    create_warehouse_schema()
