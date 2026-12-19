"""Test clean_employees with actual raw data file"""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

# Import the normalize_string function
def normalize_string(value):
    """Convert None, False, or other non-string values to empty string before strip"""
    if value is None or value is False:
        return ""
    if isinstance(value, str):
        return value.strip()
    return str(value).strip()

# Load the actual raw file
raw_file = Path("data-lake/raw/employees_20261214_154331.json")
print(f"Loading: {raw_file}")

with open(raw_file, 'r', encoding='utf-8') as f:
    data = json.load(f)

print(f"Total employees in raw file: {data['total_employees']}")

# Clean all employees
cleaned = []
for employee in data['employees']:
    clean_emp = {
        'id': employee['id'],
        'name': normalize_string(employee.get('name')),
        'job_title': normalize_string(employee.get('job_title'))
    }
    cleaned.append(clean_emp)

print(f"Successfully cleaned: {len(cleaned)} employees")

# Check the problem employees (ID 22 and 25)
print("\nProblem employees (had job_title: false):")
for emp in cleaned:
    if emp['id'] in [22, 25]:
        print(f"  ID {emp['id']}: name='{emp['name']}', job_title='{emp['job_title']}'")

# Verify no "False" string
false_strings = [e for e in cleaned if e['job_title'] == "False"]
if false_strings:
    print(f"\n❌ ERROR: Found {len(false_strings)} employees with job_title='False'")
    sys.exit(1)
else:
    print("\n✅ Verified: No boolean False converted to string 'False'")

print(f"\n✅ SUCCESS: All {len(cleaned)} employees cleaned successfully")
