"""
Import Tasks from CSV file
Template available at: data-lake/templates/tasks_template.csv
"""

import csv
import json
from pathlib import Path
from datetime import datetime, timezone

print("RH-BigData: Tasks CSV Import")
print("=" * 60)

# Define paths
template_file = Path("data-lake/templates/tasks_template.csv")
import_file = Path("data-lake/imports/tasks.csv")
raw_output = Path("data-lake/raw")
processed_output = Path("data-lake/processed")

# Create directories
import_file.parent.mkdir(parents=True, exist_ok=True)
raw_output.mkdir(parents=True, exist_ok=True)
processed_output.mkdir(parents=True, exist_ok=True)

# Check if user has provided data or use template
if import_file.exists():
    print(f"✅ Found import file: {import_file}")
    csv_file = import_file
else:
    print(f"⚠️  No import file found at: {import_file}")
    print(f"📋 Using template data from: {template_file}")
    print(f"\nTo use your own data:")
    print(f"  1. Copy {template_file}")
    print(f"  2. Save as {import_file}")
    print(f"  3. Fill with your task data")
    print(f"  4. Run this script again\n")
    csv_file = template_file

# Read CSV
tasks = []
with open(csv_file, 'r', encoding='utf-8') as f:
    reader = csv.DictReader(f)
    for row in reader:
        tasks.append({
            'task_id': int(row['task_id']) if row['task_id'] else None,
            'task_name': row['task_name'].strip() if row['task_name'] else None,
            'project_id': int(row['project_id']) if row['project_id'] else None,
            'employee_id': int(row['employee_id']) if row['employee_id'] else None,
            'start_date': row['start_date'].strip() if row['start_date'] else None,
            'end_date': row['end_date'].strip() if row['end_date'] else None,
            'estimated_hours': float(row['estimated_hours']) if row['estimated_hours'] else 0,
            'actual_hours': float(row['actual_hours']) if row['actual_hours'] else 0,
            'status': row['status'].strip() if row['status'] else None,
            'priority': row['priority'].strip() if row['priority'] else None,
            'description': row['description'].strip() if row['description'] else None
        })

print(f"📊 Loaded {len(tasks)} tasks from CSV")

# Validate employee references
employees_in_tasks = set([t['employee_id'] for t in tasks if t['employee_id']])
print(f"👥 Tasks reference {len(employees_in_tasks)} unique employees")

# Validate project references
projects_in_tasks = set([t['project_id'] for t in tasks if t['project_id']])
print(f"📁 Tasks reference {len(projects_in_tasks)} unique projects")

# Save raw data
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
raw_file = raw_output / f"tasks_{timestamp}.json"

raw_data = {
    'source': 'CSV Import',
    'source_file': str(csv_file),
    'extracted_at': datetime.now(timezone.utc).isoformat(),
    'is_template_data': csv_file == template_file,
    'tasks': tasks
}

with open(raw_file, 'w', encoding='utf-8') as f:
    json.dump(raw_data, f, indent=4, ensure_ascii=False)

print(f"💾 Raw data saved: {raw_file}")

# Process and save
processed_file = processed_output / "tasks_processed.json"

# Calculate statistics
total_estimated_hours = sum([t['estimated_hours'] for t in tasks])
total_actual_hours = sum([t['actual_hours'] for t in tasks])

processed_data = {
    'source': 'CSV Import',
    'processing_date': datetime.now(timezone.utc).isoformat(),
    'is_template_data': csv_file == template_file,
    'tasks': tasks,
    'summary': {
        'total_tasks': len(tasks),
        'unique_employees': len(employees_in_tasks),
        'unique_projects': len(projects_in_tasks),
        'completed_tasks': len([t for t in tasks if t['status'] == 'completed']),
        'in_progress_tasks': len([t for t in tasks if t['status'] == 'in_progress']),
        'not_started_tasks': len([t for t in tasks if t['status'] == 'not_started']),
        'total_estimated_hours': total_estimated_hours,
        'total_actual_hours': total_actual_hours
    }
}

with open(processed_file, 'w', encoding='utf-8') as f:
    json.dump(processed_data, f, indent=4, ensure_ascii=False)

print(f"✅ Processed data saved: {processed_file}")
print(f"\nSummary:")
print(f"  - Total Tasks: {processed_data['summary']['total_tasks']}")
print(f"  - Employees Assigned: {processed_data['summary']['unique_employees']}")
print(f"  - Projects: {processed_data['summary']['unique_projects']}")
print(f"  - Completed: {processed_data['summary']['completed_tasks']}")
print(f"  - In Progress: {processed_data['summary']['in_progress_tasks']}")
print(f"  - Not Started: {processed_data['summary']['not_started_tasks']}")
print(f"  - Estimated Hours: {processed_data['summary']['total_estimated_hours']:.0f}")
print(f"  - Actual Hours: {processed_data['summary']['total_actual_hours']:.0f}")

if csv_file == template_file:
    print(f"\n⚠️  NOTE: Using TEMPLATE DATA (not real tasks)")
    print(f"   This is placeholder data for testing and development.")
