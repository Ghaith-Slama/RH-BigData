"""
Example queries to demonstrate Data Warehouse functionality
"""

import psycopg2
from db_connection import get_db_connection
from tabulate import tabulate


def run_sample_queries():
    """Run sample analytical queries on the warehouse"""
    
    conn = None
    cursor = None
    
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        
        print("RH-BigData: Data Warehouse Sample Queries")
        print("=" * 60)
        
        # Query 1: Total employees by job category
        print("\n1. Employees by Job Category:")
        print("-" * 60)
        cursor.execute("""
            SELECT 
                j.job_category,
                COUNT(e.employee_key) as total_employees
            FROM dim_jobs j
            LEFT JOIN dim_employees e ON j.job_key = e.job_key 
                AND e.is_current = TRUE
            GROUP BY j.job_category
            ORDER BY total_employees DESC;
        """)
        
        results = cursor.fetchall()
        print(tabulate(results, headers=["Job Category", "Employees"], tablefmt="grid"))
        
        # Query 2: Department hierarchy levels
        print("\n2. Department Hierarchy Distribution:")
        print("-" * 60)
        cursor.execute("""
            SELECT 
                department_level,
                COUNT(*) as department_count
            FROM dim_departments
            WHERE is_current = TRUE
            GROUP BY department_level
            ORDER BY department_level;
        """)
        
        results = cursor.fetchall()
        print(tabulate(results, headers=["Level", "Departments"], tablefmt="grid"))
        
        # Query 3: Detailed employee list with all dimensions
        print("\n3. Complete Employee List (First 10):")
        print("-" * 60)
        cursor.execute("""
            SELECT 
                e.employee_id,
                e.employee_name,
                d.department_name,
                j.job_title,
                j.job_category,
                d.department_level
            FROM dim_employees e
            LEFT JOIN dim_departments d ON e.department_key = d.department_key
            LEFT JOIN dim_jobs j ON e.job_key = j.job_key
            WHERE e.is_current = TRUE
            ORDER BY e.employee_id
            LIMIT 10;
        """)
        
        results = cursor.fetchall()
        print(tabulate(results, 
                      headers=["ID", "Name", "Department", "Job Title", "Category", "Dept Level"],
                      tablefmt="grid"))
        
        # Query 4: Job title distribution
        print("\n4. Job Title Distribution:")
        print("-" * 60)
        cursor.execute("""
            SELECT 
                j.job_title,
                j.job_category,
                COUNT(e.employee_key) as employee_count
            FROM dim_jobs j
            LEFT JOIN dim_employees e ON j.job_key = e.job_key 
                AND e.is_current = TRUE
            GROUP BY j.job_title, j.job_category
            ORDER BY employee_count DESC;
        """)
        
        results = cursor.fetchall()
        print(tabulate(results, headers=["Job Title", "Category", "Employees"], tablefmt="grid"))
        
        # Query 5: Fact table snapshot
        print("\n5. Current Snapshot from Fact Table:")
        print("-" * 60)
        cursor.execute("""
            SELECT 
                snapshot_date,
                COUNT(*) as total_employees,
                COUNT(CASE WHEN is_active THEN 1 END) as active_employees
            FROM fact_employees
            GROUP BY snapshot_date
            ORDER BY snapshot_date DESC;
        """)
        
        results = cursor.fetchall()
        print(tabulate(results, 
                      headers=["Snapshot Date", "Total", "Active"],
                      tablefmt="grid"))
        
        # Summary statistics
        print("\n" + "=" * 60)
        print("WAREHOUSE STATISTICS SUMMARY")
        print("=" * 60)
        
        cursor.execute("SELECT COUNT(*) FROM dim_departments WHERE is_current = TRUE;")
        dept_count = cursor.fetchone()[0]
        
        cursor.execute("SELECT COUNT(*) FROM dim_jobs;")
        job_count = cursor.fetchone()[0]
        
        cursor.execute("SELECT COUNT(*) FROM dim_employees WHERE is_current = TRUE;")
        emp_count = cursor.fetchone()[0]
        
        cursor.execute("SELECT COUNT(*) FROM fact_employees;")
        fact_count = cursor.fetchone()[0]
        
        cursor.execute("SELECT COUNT(*) FROM etl_metadata WHERE status = 'SUCCESS';")
        etl_success_count = cursor.fetchone()[0]
        
        print(f"Active Departments:     {dept_count}")
        print(f"Job Titles:             {job_count}")
        print(f"Active Employees:       {emp_count}")
        print(f"Fact Records:           {fact_count}")
        print(f"Successful ETL Runs:    {etl_success_count}")
        
        print("\n✅ Data Warehouse is fully operational!")
        
    except Exception as e:
        print(f"❌ Query error: {e}")
    
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()


if __name__ == "__main__":
    run_sample_queries()
