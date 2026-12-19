

import os
import xmlrpc.client
from pathlib import Path
from dotenv import load_dotenv


class OdooConnection:
    """Manages secure Odoo XML-RPC connections using environment variables"""
    
    def __init__(self):
        # Load environment variables from project root .env file
        env_path = Path(__file__).parent.parent / ".env"
        load_dotenv(dotenv_path=env_path)
        
        # Read Odoo configuration from environment
        self.url = os.getenv("ODOO_URL")
        self.database = os.getenv("ODOO_DATABASE")
        self.username = os.getenv("ODOO_USERNAME")
        self.password = os.getenv("ODOO_PASSWORD")
        
        # Validate required configuration
        missing_vars = []
        if not self.url:
            missing_vars.append("ODOO_URL")
        if not self.database:
            missing_vars.append("ODOO_DATABASE")
        if not self.username:
            missing_vars.append("ODOO_USERNAME")
        if not self.password:
            missing_vars.append("ODOO_PASSWORD")
        
        if missing_vars:
            raise ValueError(
                f"Missing required Odoo configuration in .env file: {', '.join(missing_vars)}\n"
                f"Please ensure all ODOO_* variables are set."
            )
        
        # Connection objects (initialized on connect)
        self.common = None
        self.models = None
        self.uid = None
    
    def connect(self):
        """
        Establish connection to Odoo and authenticate
        
        Returns:
            tuple: (models, uid, password) for use in execute_kw calls
        
        Raises:
            ConnectionError: If connection or authentication fails
        """
        try:
            # Connect to common endpoint for authentication
            self.common = xmlrpc.client.ServerProxy(
                f"{self.url}/xmlrpc/2/common"
            )
            
            # Authenticate
            self.uid = self.common.authenticate(
                self.database,
                self.username,
                self.password,
                {}
            )
            
            if not self.uid:
                raise ConnectionError(
                    f"Odoo authentication failed for user '{self.username}' on database '{self.database}'. "
                    f"Please verify credentials in .env file."
                )
            
            # Connect to models endpoint for data access
            self.models = xmlrpc.client.ServerProxy(
                f"{self.url}/xmlrpc/2/object"
            )
            
            return self.models, self.uid, self.password
        
        except xmlrpc.client.Fault as e:
            raise ConnectionError(f"Odoo XML-RPC error: {e}") from e
        except Exception as e:
            raise ConnectionError(
                f"Failed to connect to Odoo at {self.url}: {e}\n"
                f"Please ensure Odoo is running and connection parameters are correct."
            ) from e
    
    def test_connection(self):
        """
        Test connection and return server information
        
        Returns:
            tuple: (success: bool, message: str)
        """
        try:
            self.connect()
            
            # Get Odoo version info
            version_info = self.common.version()
            server_version = version_info.get('server_version', 'Unknown')
            
            return True, f"Connected to Odoo {server_version} (User ID: {self.uid})"
        
        except Exception as e:
            return False, str(e)


def get_odoo_connection():
    """
    Convenience function to get authenticated Odoo connection
    
    Returns:
        tuple: (models, database, uid, password) ready for execute_kw calls
    
    Example:
        models, database, uid, password = get_odoo_connection()
        employees = models.execute_kw(
            database, uid, password,
            'hr.employee', 'search_read',
            [[]], {'fields': ['name'], 'limit': 10}
        )
    """
    odoo = OdooConnection()
    models, uid, password = odoo.connect()
    return models, odoo.database, uid, password


if __name__ == "__main__":
    """Test the Odoo connection"""
    print("Testing Odoo Connection...")
    print("-" * 60)
    
    try:
        odoo = OdooConnection()
        print(f"URL: {odoo.url}")
        print(f"Database: {odoo.database}")
        print(f"Username: {odoo.username}")
        print()
        
        success, message = odoo.test_connection()
        
        if success:
            print("✅ Connection successful!")
            print(f"   {message}")
        else:
            print("❌ Connection failed!")
            print(f"   {message}")
    
    except Exception as e:
        print(f"❌ Error: {e}")
