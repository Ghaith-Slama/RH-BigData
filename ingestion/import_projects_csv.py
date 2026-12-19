"""
Import Projects from CSV file
Template available at: data-lake/templates/projects_template.csv
"""

import csv
import json
from pathlib import Path
from datetime import datetime, timezone

print("RH-BigData: Projects CSV Import")
print("=" * 60)

# Define paths
template_file = Path("data-lake/templates/projects_template.csv")
import_file = Path("data-lake/imports/projects.csv")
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
    print(f"  3. Fill with your project data")
    print(f"  4. Run this script again\n")
    csv_file = template_file

# Read CSV
projects = []
with open(csv_file, 'r', encoding='utf-8') as f:
    reader = csv.DictReader(f)
    for row in reader:
        projects.append({
            'project_id': int(row['project_id']) if row['project_id'] else None,
            'project_name': row['project_name'].strip() if row['project_name'] else None,
            'start_date': row['start_date'].strip() if row['start_date'] else None,
            'end_date': row['end_date'].strip() if row['end_date'] else None,
            'status': row['status'].strip() if row['status'] else None,
            'priority': row['priority'].strip() if row['priority'] else None,
            'description': row['description'].strip() if row['description'] else None
        })

print(f"📊 Loaded {len(projects)} projects from CSV")

# Save raw data
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
raw_file = raw_output / f"projects_{timestamp}.json"

raw_data = {
    'source': 'CSV Import',
    'source_file': str(csv_file),
    'extracted_at': datetime.now(timezone.utc).isoformat(),
    'is_template_data': csv_file == template_file,
    'projects': projects
}

with open(raw_file, 'w', encoding='utf-8') as f:
    json.dump(raw_data, f, indent=4, ensure_ascii=False)

print(f"💾 Raw data saved: {raw_file}")

# Process and save
processed_file = processed_output / "projects_processed.json"

processed_data = {
    'source': 'CSV Import',
    'processing_date': datetime.now(timezone.utc).isoformat(),
    'is_template_data': csv_file == template_file,
    'projects': projects,
    'summary': {
        'total_projects': len(projects),
        'active_projects': len([p for p in projects if p['status'] == 'in_progress']),
        'completed_projects': len([p for p in projects if p['status'] == 'completed'])
    }
}

with open(processed_file, 'w', encoding='utf-8') as f:
    json.dump(processed_data, f, indent=4, ensure_ascii=False)

print(f"✅ Processed data saved: {processed_file}")
print(f"\nSummary:")
print(f"  - Total Projects: {processed_data['summary']['total_projects']}")
print(f"  - Active: {processed_data['summary']['active_projects']}")
print(f"  - Completed: {processed_data['summary']['completed_projects']}")

if csv_file == template_file:
    print(f"\n⚠️  NOTE: Using TEMPLATE DATA (not real projects)")
    print(f"   This is placeholder data for testing and development.")
