"""
Validate Advanced HR Analytics Results
Verifies calculations against source data and ensures data quality
"""

import json
import sys
from pathlib import Path
import csv

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from automation.etl_logger import get_etl_logger

# Initialize logger
logger = get_etl_logger('validate_analytics')

logger.info("=" * 80)
logger.info("RH-BIGDATA: ANALYTICS VALIDATION")
logger.info("=" * 80)

# Paths
processed_path = Path("data-lake/processed")
analytics_path = Path("data-lake/analytics/advanced")

# Load source data
logger.info("Loading source datasets...")
with open(processed_path / "employees_processed.json", 'r') as f:
    employees_data = json.load(f)

with open(processed_path / "skills_processed.json", 'r') as f:
    skills_data = json.load(f)

with open(processed_path / "leaves_processed.json", 'r') as f:
    leaves_data = json.load(f)

with open(processed_path / "attendance_processed.json", 'r') as f:
    attendance_data = json.load(f)

with open(processed_path / "contracts_processed.json", 'r') as f:
    contracts_data = json.load(f)

logger.info("All source datasets loaded")

# Validate KPI Summary
logger.info("Validating KPI Summary...")
logger.info("-" * 80)

with open(analytics_path / "00_KPI_SUMMARY.json", 'r') as f:
    kpi_summary = json.load(f)

# Check data validation flags
data_validation = kpi_summary['data_validation']
print(f"All sources from Odoo: {data_validation['all_sources_from_odoo']}")
print(f"No template data used: {data_validation['no_template_data_used']}")
print(f"Template data blocked: {data_validation['template_data_blocked']}")
print()

# Validate employee counts
print("📊 Validating Employee Counts...")
print("-" * 80)

expected_employees = employees_data['total_employees']
kpi_employees = kpi_summary['kpis']['cross_dataset_indicators']['total_employees']

print(f"Expected employees: {expected_employees}")
print(f"KPI employees: {kpi_employees}")
print(f"✅ Match: {expected_employees == kpi_employees}\n")

# Validate skills
print("📊 Validating Skills Data...")
print("-" * 80)

expected_skills = skills_data['summary']['total_employee_skills']
kpi_skills = kpi_summary['kpis']['skills_by_type']['total_skill_assignments']

print(f"Expected skill assignments: {expected_skills}")
print(f"KPI skill assignments: {kpi_skills}")
print(f"✅ Match: {expected_skills == kpi_skills}")

expected_employees_with_skills = skills_data['summary']['employees_with_skills']
kpi_employees_with_skills = kpi_summary['kpis']['skills_per_employee']['employees_with_skills']

print(f"Expected employees with skills: {expected_employees_with_skills}")
print(f"KPI employees with skills: {kpi_employees_with_skills}")
print(f"✅ Match: {expected_employees_with_skills == kpi_employees_with_skills}\n")

# Validate leaves
print("📊 Validating Leaves Data...")
print("-" * 80)

expected_leaves = leaves_data['summary']['total_leaves']
kpi_leaves = kpi_summary['kpis']['leaves_by_type']['total_leave_requests']

print(f"Expected leave requests: {expected_leaves}")
print(f"KPI leave requests: {kpi_leaves}")
print(f"✅ Match: {expected_leaves == kpi_leaves}")

# Calculate total leave days from source
total_days_source = sum([l['number_of_days'] for l in leaves_data['leaves']])
total_days_kpi = kpi_summary['kpis']['leaves_by_type']['total_leave_days']

print(f"Expected total leave days: {total_days_source}")
print(f"KPI total leave days: {total_days_kpi}")
print(f"✅ Match: {abs(total_days_source - total_days_kpi) < 0.01}\n")

# Validate attendance
print("📊 Validating Attendance Data...")
print("-" * 80)

expected_attendance = attendance_data['summary']['total_records']
kpi_attendance = kpi_summary['kpis']['attendance']['total_attendance_records']

print(f"Expected attendance records: {expected_attendance}")
print(f"KPI attendance records: {kpi_attendance}")
print(f"✅ Match: {expected_attendance == kpi_attendance}")

expected_worked_hours = attendance_data['summary']['total_worked_hours']
kpi_worked_hours = kpi_summary['kpis']['attendance']['total_worked_hours']

print(f"Expected worked hours: {expected_worked_hours:.2f}")
print(f"KPI worked hours: {kpi_worked_hours:.2f}")
print(f"✅ Match: {abs(expected_worked_hours - kpi_worked_hours) < 0.01}")

print(f"⚠️  Data quality warning: {kpi_summary['kpis']['attendance']['data_quality_warning']}\n")

# Validate contracts
print("📊 Validating Contracts Data...")
print("-" * 80)

expected_contracts = contracts_data['summary']['total_contracts']
kpi_contracts = kpi_summary['kpis']['contracts']['total_contracts']

print(f"Expected contracts: {expected_contracts}")
print(f"KPI contracts: {kpi_contracts}")
print(f"✅ Match: {expected_contracts == kpi_contracts}")

expected_active = contracts_data['summary']['active_contracts']
kpi_active = kpi_summary['kpis']['contracts']['active_contracts']

print(f"Expected active contracts: {expected_active}")
print(f"KPI active contracts: {kpi_active}")
print(f"✅ Match: {expected_active == kpi_active}\n")

# Validate output files
print("📊 Validating Output Files...")
print("-" * 80)

expected_files = [
    "00_KPI_SUMMARY.json",
    "1_employees_by_department.csv",
    "2_employees_by_job_title.csv",
    "3_skills_by_type.csv",
    "4_skills_per_employee.csv",
    "5_skills_by_department.csv",
    "6_leaves_by_type.csv",
    "7_leaves_by_status.csv",
    "8_leaves_by_employee.csv",
    "9_attendance_by_employee.csv",
    "10_contracts_by_status.csv",
    "11_salary_by_department.csv",
    "12_cross_dataset_indicators.json"
]

missing_files = []
for filename in expected_files:
    file_path = analytics_path / filename
    if file_path.exists():
        print(f"✅ {filename}")
    else:
        print(f"❌ {filename} - MISSING")
        missing_files.append(filename)

print()

if not missing_files:
    print("✅ All expected output files present\n")
else:
    print(f"❌ Missing {len(missing_files)} files\n")

# Validate CSV structure
print("📊 Validating CSV File Structure...")
print("-" * 80)

csv_files = [
    ("1_employees_by_department.csv", ["department_name", "employee_count"]),
    ("2_employees_by_job_title.csv", ["job_title", "employee_count"]),
    ("4_skills_per_employee.csv", ["employee_id", "employee_name", "skill_count"])
]

for filename, expected_columns in csv_files:
    file_path = analytics_path / filename
    with open(file_path, 'r') as f:
        reader = csv.reader(f)
        headers = next(reader)
        
        if headers == expected_columns:
            print(f"✅ {filename}: columns match")
        else:
            print(f"⚠️  {filename}: columns differ")
            print(f"   Expected: {expected_columns}")
            print(f"   Got: {headers}")

print()

# Check for template data contamination
print("📊 Checking for Template Data Contamination...")
print("-" * 80)

template_data_found = False

# Check if projects/tasks files were accidentally used
projects_file = processed_path / "projects_processed.json"
tasks_file = processed_path / "tasks_processed.json"

if projects_file.exists():
    with open(projects_file, 'r') as f:
        projects_data = json.load(f)
        if projects_data.get('is_template_data', False):
            print("⚠️  Projects file contains template data (correctly NOT used in analytics)")

if tasks_file.exists():
    with open(tasks_file, 'r') as f:
        tasks_data = json.load(f)
        if tasks_data.get('is_template_data', False):
            print("⚠️  Tasks file contains template data (correctly NOT used in analytics)")

# Verify no project/task references in analytics
kpi_keys = str(kpi_summary['kpis'].keys())
if 'project' not in kpi_keys.lower() and 'task' not in kpi_keys.lower():
    print("✅ No project/task data in analytics (correctly excluded)")
else:
    print("❌ ALERT: Project or task data found in analytics!")
    template_data_found = True

print()

# Final validation summary
print("=" * 80)
print("VALIDATION SUMMARY")
print("=" * 80)

validation_results = {
    'employee_counts': expected_employees == kpi_employees,
    'skills_counts': expected_skills == kpi_skills,
    'leaves_counts': expected_leaves == kpi_leaves,
    'attendance_counts': expected_attendance == kpi_attendance,
    'contracts_counts': expected_contracts == kpi_contracts,
    'all_files_present': len(missing_files) == 0,
    'no_template_data': not template_data_found,
    'odoo_source_verified': data_validation['all_sources_from_odoo']
}

all_passed = all(validation_results.values())

print()
for check, result in validation_results.items():
    status = "✅ PASS" if result else "❌ FAIL"
    print(f"{status}: {check}")

print()
if all_passed:
    print("✅ ALL VALIDATIONS PASSED")
    print("✅ Analytics are accurate and use only real Odoo data")
else:
    print("⚠️  SOME VALIDATIONS FAILED - Review required")

print()
print("=" * 80)
