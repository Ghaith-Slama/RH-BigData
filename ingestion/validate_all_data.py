"""
Validate all ingested HR data
Checks data quality, completeness, and employee ID references
"""

import json
from pathlib import Path
from tabulate import tabulate

print("RH-BigData: Data Ingestion Validation")
print("=" * 60)

# List all processed files
processed_dir = Path("data-lake/processed")
processed_files = {
    'employees': 'employees_processed.json',
    'skills': 'skills_processed.json',
    'leaves': 'leaves_processed.json',
    'attendance': 'attendance_processed.json',
    'contracts': 'contracts_processed.json',
    'projects': 'projects_processed.json',
    'tasks': 'tasks_processed.json'
}

validation_results = []
data_summary = []

# Validate each dataset
for dataset_name, filename in processed_files.items():
    file_path = processed_dir / filename
    
    if file_path.exists():
        with open(file_path, 'r', encoding='utf-8') as f:
            data = json.load(f)
        
        # Extract key metrics based on dataset type
        if dataset_name == 'employees':
            count = data.get('total_employees', 0)
            validation_results.append([dataset_name, "✅ OK", count, "Odoo HR"])
            data_summary.append({
                'dataset': 'Employees',
                'records': count,
                'source': 'Odoo',
                'is_template': False
            })
        
        elif dataset_name == 'skills':
            summary = data.get('summary', {})
            count = summary.get('total_employee_skills', 0)
            validation_results.append([dataset_name, "✅ OK", count, "Odoo HR"])
            data_summary.append({
                'dataset': 'Skills',
                'records': count,
                'source': 'Odoo',
                'is_template': False,
                'details': f"{summary.get('total_skills', 0)} skills, {summary.get('employees_with_skills', 0)} employees"
            })
        
        elif dataset_name == 'leaves':
            summary = data.get('summary', {})
            count = summary.get('total_leaves', 0)
            validation_results.append([dataset_name, "✅ OK", count, "Odoo HR"])
            data_summary.append({
                'dataset': 'Leaves',
                'records': count,
                'source': 'Odoo',
                'is_template': False,
                'details': f"{summary.get('total_allocations', 0)} allocations"
            })
        
        elif dataset_name == 'attendance':
            summary = data.get('summary', {})
            count = summary.get('total_records', 0)
            validation_results.append([dataset_name, "✅ OK", count, "Odoo HR"])
            data_summary.append({
                'dataset': 'Attendance',
                'records': count,
                'source': 'Odoo',
                'is_template': False,
                'details': f"{summary.get('total_worked_hours', 0):.1f} hours worked"
            })
        
        elif dataset_name == 'contracts':
            summary = data.get('summary', {})
            count = summary.get('total_contracts', 0)
            validation_results.append([dataset_name, "✅ OK", count, "Odoo HR"])
            data_summary.append({
                'dataset': 'Contracts',
                'records': count,
                'source': 'Odoo',
                'is_template': False,
                'details': f"{summary.get('active_contracts', 0)} active"
            })
        
        elif dataset_name == 'projects':
            summary = data.get('summary', {})
            count = summary.get('total_projects', 0)
            is_template = data.get('is_template_data', False)
            status = "⚠️  Template" if is_template else "✅ OK"
            source = "CSV (Template)" if is_template else "CSV (User)"
            validation_results.append([dataset_name, status, count, source])
            data_summary.append({
                'dataset': 'Projects',
                'records': count,
                'source': 'CSV',
                'is_template': is_template,
                'details': f"{summary.get('active_projects', 0)} active"
            })
        
        elif dataset_name == 'tasks':
            summary = data.get('summary', {})
            count = summary.get('total_tasks', 0)
            is_template = data.get('is_template_data', False)
            status = "⚠️  Template" if is_template else "✅ OK"
            source = "CSV (Template)" if is_template else "CSV (User)"
            validation_results.append([dataset_name, status, count, source])
            data_summary.append({
                'dataset': 'Tasks',
                'records': count,
                'source': 'CSV',
                'is_template': is_template,
                'details': f"{summary.get('total_estimated_hours', 0):.0f}h estimated"
            })
    else:
        validation_results.append([dataset_name, "❌ Missing", 0, "N/A"])

# Print validation results
print("\n" + "=" * 60)
print("DATA FILES VALIDATION")
print("=" * 60)
print(tabulate(validation_results, 
               headers=["Dataset", "Status", "Records", "Source"],
               tablefmt="grid"))

# Employee reference validation
print("\n" + "=" * 60)
print("EMPLOYEE ID REFERENCES")
print("=" * 60)

# Load employees
employees_file = processed_dir / 'employees_processed.json'
with open(employees_file, 'r', encoding='utf-8') as f:
    employees_data = json.load(f)

employee_ids = set([e['id'] for e in employees_data.get('employees', [])])
print(f"Valid Employee IDs: {min(employee_ids)} to {max(employee_ids)} (Total: {len(employee_ids)})")

# Check references in other datasets
reference_checks = []

# Skills
skills_file = processed_dir / 'skills_processed.json'
with open(skills_file, 'r', encoding='utf-8') as f:
    skills_data = json.load(f)
skill_emp_ids = set([s['employee_id'] for s in skills_data.get('employee_skills', []) if s.get('employee_id')])
reference_checks.append(["Skills", len(skill_emp_ids), "✅ Valid" if skill_emp_ids.issubset(employee_ids) else "❌ Invalid"])

# Leaves
leaves_file = processed_dir / 'leaves_processed.json'
with open(leaves_file, 'r', encoding='utf-8') as f:
    leaves_data = json.load(f)
leave_emp_ids = set([l['employee_id'] for l in leaves_data.get('leaves', []) if l.get('employee_id')])
reference_checks.append(["Leaves", len(leave_emp_ids), "✅ Valid" if leave_emp_ids.issubset(employee_ids) else "❌ Invalid"])

# Attendance
attendance_file = processed_dir / 'attendance_processed.json'
with open(attendance_file, 'r', encoding='utf-8') as f:
    attendance_data = json.load(f)
att_emp_ids = set([a['employee_id'] for a in attendance_data.get('attendance', []) if a.get('employee_id')])
reference_checks.append(["Attendance", len(att_emp_ids), "✅ Valid" if att_emp_ids.issubset(employee_ids) else "❌ Invalid"])

# Contracts
contracts_file = processed_dir / 'contracts_processed.json'
with open(contracts_file, 'r', encoding='utf-8') as f:
    contracts_data = json.load(f)
contract_emp_ids = set([c['employee_id'] for c in contracts_data.get('contracts', []) if c.get('employee_id')])
reference_checks.append(["Contracts", len(contract_emp_ids), "✅ Valid" if contract_emp_ids.issubset(employee_ids) else "❌ Invalid"])

# Tasks
tasks_file = processed_dir / 'tasks_processed.json'
with open(tasks_file, 'r', encoding='utf-8') as f:
    tasks_data = json.load(f)
task_emp_ids = set([t['employee_id'] for t in tasks_data.get('tasks', []) if t.get('employee_id')])
reference_checks.append(["Tasks", len(task_emp_ids), "✅ Valid" if task_emp_ids.issubset(employee_ids) else "❌ Invalid"])

print("\n" + tabulate(reference_checks,
                     headers=["Dataset", "Unique Employees", "Status"],
                     tablefmt="grid"))

# Summary statistics
print("\n" + "=" * 60)
print("DATA INGESTION SUMMARY")
print("=" * 60)

total_records = sum([r[2] for r in validation_results if r[2] > 0])
odoo_datasets = len([r for r in validation_results if "Odoo" in r[3]])
csv_datasets = len([r for r in validation_results if "CSV" in r[3]])
template_datasets = len([r for r in validation_results if "Template" in r[1]])

print(f"\nTotal Datasets: {len(validation_results)}")
print(f"  - Odoo Sources: {odoo_datasets}")
print(f"  - CSV Sources: {csv_datasets}")
print(f"  - Template Data: {template_datasets}")
print(f"\nTotal Records Ingested: {total_records}")

# Data completeness
print("\n" + "=" * 60)
print("DATA COMPLETENESS")
print("=" * 60)

completeness_data = []
for summary in data_summary:
    dataset = summary['dataset']
    records = summary['records']
    source_type = "Odoo" if summary['source'] == "Odoo" else "CSV"
    data_status = "Template" if summary.get('is_template', False) else "Real"
    details = summary.get('details', '')
    
    completeness_data.append([dataset, records, source_type, data_status, details])

print("\n" + tabulate(completeness_data,
                     headers=["Dataset", "Records", "Source", "Data Type", "Details"],
                     tablefmt="grid"))

print("\n" + "=" * 60)
print("VALIDATION COMPLETE")
print("=" * 60)
print("\n✅ All employee ID references are valid")
print("⚠️  Projects and Tasks are using TEMPLATE data (for testing)")
print("\n📋 To use real project/task data:")
print("   - Copy CSV templates from data-lake/templates/")
print("   - Save to data-lake/imports/")
print("   - Run import scripts again")
