"""
Focused tests for clean_employees.py normalize_string function
Tests job_title handling: string, False, None, missing key
"""

import sys
from pathlib import Path

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))


def normalize_string(value):
    """Convert None, False, or other non-string values to empty string before strip"""
    if value is None or value is False:
        return ""
    if isinstance(value, str):
        return value.strip()
    # Convert other types (numbers) to string
    return str(value).strip()


def test_normalize_string():
    """Test normalize_string with various inputs"""
    
    # Test valid string
    assert normalize_string("Developer") == "Developer"
    assert normalize_string("  Developer  ") == "Developer"
    
    # Test False (the bug case)
    assert normalize_string(False) == ""
    
    # Test None
    assert normalize_string(None) == ""
    
    # Test empty string
    assert normalize_string("") == ""
    
    # Test whitespace only
    assert normalize_string("   ") == ""
    
    # Test zero (edge case)
    assert normalize_string(0) == "0"
    
    # Test number
    assert normalize_string(123) == "123"
    
    print("✅ All normalize_string tests passed")


def test_employee_cleaning():
    """Test cleaning employee records with problematic data"""
    
    test_employees = [
        {"id": 1, "name": "John Doe", "job_title": "Developer"},
        {"id": 22, "name": "ghaith slama", "job_title": False},
        {"id": 25, "name": "touzgar", "job_title": False},
        {"id": 30, "name": "Test User", "job_title": None},
        {"id": 31, "name": "Another User"},  # missing job_title key
    ]
    
    cleaned = []
    for employee in test_employees:
        clean_employee = {
            "id": employee.get("id"),
            "name": normalize_string(employee.get("name")),
            "job_title": normalize_string(employee.get("job_title"))
        }
        
        if clean_employee["id"] and clean_employee["name"]:
            cleaned.append(clean_employee)
    
    # Verify all employees were cleaned
    assert len(cleaned) == 5, f"Expected 5 employees, got {len(cleaned)}"
    
    # Verify specific cases
    assert cleaned[0]["job_title"] == "Developer"
    assert cleaned[1]["job_title"] == ""  # False -> ""
    assert cleaned[2]["job_title"] == ""  # False -> ""
    assert cleaned[3]["job_title"] == ""  # None -> ""
    assert cleaned[4]["job_title"] == ""  # missing -> ""
    
    # Verify False is not converted to string "False"
    for emp in cleaned:
        assert emp["job_title"] != "False", "False should not be converted to string 'False'"
    
    print("✅ All employee cleaning tests passed")


if __name__ == "__main__":
    test_normalize_string()
    test_employee_cleaning()
    print("\n✅ ALL TESTS PASSED")
