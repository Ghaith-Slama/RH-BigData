"""
Test script for ETL Orchestrator
Validates the orchestration logic without executing actual ETL scripts
"""

import sys
from pathlib import Path

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from automation.etl_logger import get_etl_logger, ETLLogger


def test_logger_json():
    """Test JSON logging functionality"""
    print("\n" + "=" * 60)
    print("TEST 1: JSON Logging")
    print("=" * 60)
    
    # Create logger with JSON support
    logger = get_etl_logger('test_json_logger', json_logs=True)
    
    # Set execution ID
    ETLLogger.set_execution_id('test_exec_123')
    
    # Log various messages
    logger.info("Test INFO message")
    logger.warning("Test WARNING message")
    logger.error("Test ERROR message")
    
    # Check if JSON log file was created
    log_dir = Path("logs")
    json_logs = list(log_dir.glob("etl_*.json"))
    
    if json_logs:
        print(f"✓ JSON log file created: {json_logs[-1].name}")
        
        # Read and display sample
        with open(json_logs[-1], 'r') as f:
            lines = f.readlines()
            if lines:
                print(f"✓ Sample JSON log entry:")
                print(f"  {lines[0][:200]}...")
        
        return True
    else:
        print("✗ JSON log file not created")
        return False


def test_execution_id():
    """Test execution ID context management"""
    print("\n" + "=" * 60)
    print("TEST 2: Execution ID Context")
    print("=" * 60)
    
    # Set execution ID
    test_id = "test_20261214_120000"
    ETLLogger.set_execution_id(test_id)
    
    # Retrieve it
    retrieved_id = ETLLogger.get_execution_id()
    
    if retrieved_id == test_id:
        print(f"✓ Execution ID set and retrieved correctly: {retrieved_id}")
        return True
    else:
        print(f"✗ Execution ID mismatch: set={test_id}, got={retrieved_id}")
        return False


def test_orchestrator_import():
    """Test that orchestrator module can be imported"""
    print("\n" + "=" * 60)
    print("TEST 3: Orchestrator Import")
    print("=" * 60)
    
    try:
        from automation.run_full_etl import ETLOrchestrator
        print("✓ ETLOrchestrator imported successfully")
        
        # Create instance
        orchestrator = ETLOrchestrator()
        print(f"✓ ETLOrchestrator instantiated")
        print(f"  Execution ID: {orchestrator.execution_id}")
        print(f"  Python executable: {orchestrator.python_exe}")
        print(f"  Base path: {orchestrator.base_path}")
        
        return True
    except Exception as e:
        print(f"✗ Failed to import orchestrator: {e}")
        return False


def test_script_paths():
    """Test that all required ETL scripts exist"""
    print("\n" + "=" * 60)
    print("TEST 4: ETL Script Paths")
    print("=" * 60)
    
    base_path = Path(__file__).parent.parent
    
    scripts = {
        'Extraction': [
            'ingestion/export_employees.py',
            'ingestion/export_skills.py',
            'ingestion/export_leaves.py',
            'ingestion/export_attendance.py',
            'ingestion/export_contracts.py',
        ],
        'Cleaning': [
            'ingestion/clean_employees.py',
            'ingestion/clean_skills.py',
            'ingestion/clean_leaves.py',
            'ingestion/clean_attendance.py',
            'ingestion/clean_contracts.py',
        ],
        'Analytics': [
            'spark/advanced_hr_analytics.py',
        ],
        'Warehouse': [
            'warehouse/load_employees.py',
            'warehouse/validate_warehouse.py',
        ]
    }
    
    all_found = True
    
    for category, script_list in scripts.items():
        print(f"\n{category}:")
        for script in script_list:
            script_path = base_path / script
            if script_path.exists():
                print(f"  ✓ {script}")
            else:
                print(f"  ✗ {script} [NOT FOUND]")
                all_found = False
    
    return all_found


def test_sensitive_data_filtering():
    """Test that sensitive data is filtered from logs"""
    print("\n" + "=" * 60)
    print("TEST 5: Sensitive Data Filtering")
    print("=" * 60)
    
    logger = get_etl_logger('test_sensitive_filter')
    
    # Log messages with sensitive data
    test_messages = [
        "Connecting with password=secret123",
        "ODOO_PASSWORD=supersecret",
        "DB_PASSWORD=dbpass456",
        "postgresql://user:mypassword@localhost/db"
    ]
    
    print("\nLogging sensitive data...")
    for msg in test_messages:
        logger.info(msg)
    
    # Check log file
    log_dir = Path("logs")
    log_files = sorted(log_dir.glob("etl_*.log"))
    
    if log_files:
        latest_log = log_files[-1]
        with open(latest_log, 'r', encoding='utf-8') as f:
            content = f.read()
        
        # Check if passwords are filtered
        if 'secret123' in content or 'supersecret' in content or 'mypassword' in content:
            print("✗ Passwords found in log file (filtering failed)")
            return False
        elif '***' in content:
            print("✓ Sensitive data filtered (passwords replaced with ***)")
            return True
        else:
            print("? Unable to verify filtering")
            return False
    else:
        print("✗ No log file found")
        return False


def main():
    """Run all tests"""
    print("\n" + "=" * 60)
    print("RH-BIGDATA: ETL ORCHESTRATOR TESTS")
    print("=" * 60)
    
    tests = [
        ("Orchestrator Import", test_orchestrator_import),
        ("ETL Script Paths", test_script_paths),
        ("Execution ID Context", test_execution_id),
        ("JSON Logging", test_logger_json),
        ("Sensitive Data Filtering", test_sensitive_data_filtering),
    ]
    
    results = []
    
    for test_name, test_func in tests:
        try:
            result = test_func()
            results.append((test_name, result))
        except Exception as e:
            print(f"\n✗ Test '{test_name}' crashed: {e}")
            results.append((test_name, False))
    
    # Summary
    print("\n" + "=" * 60)
    print("TEST SUMMARY")
    print("=" * 60)
    
    passed = sum(1 for _, result in results if result)
    total = len(results)
    
    for test_name, result in results:
        status = "PASS" if result else "FAIL"
        icon = "✓" if result else "✗"
        print(f"{icon} {test_name}: {status}")
    
    print("=" * 60)
    print(f"Results: {passed}/{total} tests passed")
    
    if passed == total:
        print("\n[SUCCESS] All tests passed!")
        return 0
    else:
        print(f"\n[WARNING] {total - passed} test(s) failed")
        return 1


if __name__ == "__main__":
    sys.exit(main())
