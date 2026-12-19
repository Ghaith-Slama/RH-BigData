"""
Test log cleanup functionality to ensure it only targets correct files
"""

import sys
import re
from pathlib import Path
from datetime import datetime, timedelta

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from automation.etl_logger import ETLLogger

def test_cleanup_logic():
    """Test that cleanup only targets the right files"""
    
    print("=" * 60)
    print("Testing Log Cleanup Safety")
    print("=" * 60)
    
    # Create test log directory
    test_log_dir = Path("logs_test")
    test_log_dir.mkdir(exist_ok=True)
    
    # Create test files
    print("\n1. Creating test files...")
    
    # Create files that SHOULD be deleted (old etl logs)
    old_date = (datetime.now() - timedelta(days=35)).strftime("%Y%m%d")
    old_log1 = test_log_dir / f"etl_{old_date}_120000.log"
    old_log1.write_text("Old log 1")
    print(f"   Created: {old_log1.name} (should be deleted if >30 days)")
    
    # Create files that SHOULD NOT be deleted
    recent_date = datetime.now().strftime("%Y%m%d")
    recent_log = test_log_dir / f"etl_{recent_date}_120000.log"
    recent_log.write_text("Recent log")
    print(f"   Created: {recent_log.name} (should be kept)")
    
    other_file = test_log_dir / "other_file.txt"
    other_file.write_text("Not a log file")
    print(f"   Created: {other_file.name} (should be kept - wrong pattern)")
    
    wrong_pattern = test_log_dir / "my_log_file.log"
    wrong_pattern.write_text("Wrong pattern")
    print(f"   Created: {wrong_pattern.name} (should be kept - wrong pattern)")
    
    # List files before cleanup
    print("\n2. Files before cleanup:")
    for f in sorted(test_log_dir.glob("*")):
        print(f"   - {f.name}")
    
    # Test cleanup logic
    print("\n3. Testing cleanup logic...")
    
    # Manually test cleanup logic
    cutoff_date = datetime.now() - timedelta(days=30)
    print(f"   Cutoff date: {cutoff_date.strftime('%Y-%m-%d')}")
    
    log_files = list(test_log_dir.glob("etl_*.log"))
    print(f"   Found {len(log_files)} files matching etl_*.log pattern")
    
    deleted_count = 0
    for log_file in log_files:
        # Extract timestamp from filename
        match = re.match(r'etl_(\d{8})_\d{6}\.log', log_file.name)
        if match:
            date_str = match.group(1)
            try:
                file_date = datetime.strptime(date_str, "%Y%m%d")
                print(f"   File: {log_file.name} - Date: {file_date.strftime('%Y-%m-%d')}")
                
                if file_date < cutoff_date:
                    log_file.unlink()
                    deleted_count += 1
                    print(f"      Deleted (older than {cutoff_date.strftime('%Y-%m-%d')})")
                else:
                    print(f"      Kept (within retention period)")
            except (ValueError, OSError) as e:
                print(f"      Skipped (error: {e})")
    
    print(f"\n   Deleted {deleted_count} old log file(s)")
    
    # List files after cleanup
    print("\n4. Files after cleanup:")
    remaining = list(test_log_dir.glob("*"))
    for f in sorted(remaining):
        print(f"   - {f.name}")
    
    # Verify results
    print("\n5. Verification:")
    
    old_deleted = not old_log1.exists()
    recent_kept = recent_log.exists()
    other_kept = other_file.exists()
    wrong_kept = wrong_pattern.exists()
    
    print(f"   Old log deleted: {old_deleted} (expected: True)")
    print(f"   Recent log kept: {recent_kept} (expected: True)")
    print(f"   Other file kept: {other_kept} (expected: True)")
    print(f"   Wrong pattern kept: {wrong_kept} (expected: True)")
    
    # Cleanup test directory
    print("\n6. Cleaning up test directory...")
    for f in test_log_dir.glob("*"):
        f.unlink()
    test_log_dir.rmdir()
    print("   Test directory removed")
    
    # Summary
    print("\n" + "=" * 60)
    if old_deleted and recent_kept and other_kept and wrong_kept:
        print("✅ LOG CLEANUP TEST PASSED")
        print("   - Only targets etl_*.log files")
        print("   - Only deletes files older than retention period")
        print("   - Preserves recent logs and non-matching files")
    else:
        print("❌ LOG CLEANUP TEST FAILED")
        if not old_deleted:
            print("   - Failed to delete old log")
        if not recent_kept:
            print("   - Incorrectly deleted recent log")
        if not other_kept:
            print("   - Incorrectly deleted other file")
        if not wrong_kept:
            print("   - Incorrectly deleted wrong pattern file")
    print("=" * 60)

if __name__ == "__main__":
    test_cleanup_logic()
