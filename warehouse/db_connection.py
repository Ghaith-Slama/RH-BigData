"""
PostgreSQL Data Warehouse Connection Module
Provides secure database connection using environment variables
"""

import os
import psycopg2
from psycopg2 import pool
from dotenv import load_dotenv
from pathlib import Path

# Load environment variables
env_path = Path(__file__).parent.parent / ".env"
load_dotenv(dotenv_path=env_path)


class DatabaseConnection:
    """Manages PostgreSQL connection for the RH Data Warehouse"""
    
    def __init__(self):
        self.host = os.getenv("DB_HOST")
        self.port = os.getenv("DB_PORT")
        self.database = os.getenv("DB_NAME")
        self.user = os.getenv("DB_USER")
        self.password = os.getenv("DB_PASSWORD")
        
        # Validate required environment variables
        if not all([self.host, self.port, self.database, self.user, self.password]):
            raise ValueError(
                "Missing database configuration. "
                "Please ensure all DB_* variables are set in .env file"
            )
    
    def get_connection(self):
        """Create and return a new database connection"""
        try:
            conn = psycopg2.connect(
                host=self.host,
                port=self.port,
                database=self.database,
                user=self.user,
                password=self.password
            )
            return conn
        except psycopg2.Error as e:
            raise ConnectionError(f"Failed to connect to database: {e}")
    
    def test_connection(self):
        """Test database connection and return server version"""
        conn = None
        try:
            conn = self.get_connection()
            cursor = conn.cursor()
            cursor.execute("SELECT version();")
            version = cursor.fetchone()[0]
            cursor.close()
            return True, version
        except Exception as e:
            return False, str(e)
        finally:
            if conn:
                conn.close()


def get_db_connection():
    """Convenience function to get a database connection"""
    db = DatabaseConnection()
    return db.get_connection()


if __name__ == "__main__":
    """Test the database connection"""
    print("Testing PostgreSQL Data Warehouse connection...")
    print("-" * 60)
    
    try:
        db = DatabaseConnection()
        print(f"Host: {db.host}")
        print(f"Port: {db.port}")
        print(f"Database: {db.database}")
        print(f"User: {db.user}")
        print()
        
        success, result = db.test_connection()
        
        if success:
            print("✅ Connection successful!")
            print(f"PostgreSQL version: {result}")
        else:
            print("❌ Connection failed!")
            print(f"Error: {result}")
    
    except Exception as e:
        print(f"❌ Error: {e}")
