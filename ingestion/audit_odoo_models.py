"""
Odoo HR Models Audit Script
Discovers available HR-related models and checks for data availability
"""

import xmlrpc.client
from getpass import getpass
from datetime import datetime
import json
from pathlib import Path

# Odoo connection configuration
url = "http://localhost:8069"
database = "neondb"
username = "admin"

print("RH-BigData: Odoo Models Audit")
print("=" * 60)
print()

# Get password
password = getpass("Odoo password: ")

# Connect to Odoo
print("\nConnecting to Odoo...")
common = xmlrpc.client.ServerProxy(f"{url}/xmlrpc/2/common")

uid = common.authenticate(database, username, password, {})

if not uid:
    print("❌ Authentication failed!")
    raise SystemExit(1)

print("✅ Connected successfully!")

# Access models
models = xmlrpc.client.ServerProxy(f"{url}/xmlrpc/2/object")

print("\n" + "=" * 60)
print("SEARCHING FOR HR-RELATED MODELS")
print("=" * 60)

# List of HR models to check
hr_models_to_check = [
    # Core HR
    'hr.employee',
    'hr.department',
    'hr.job',
    
    # Skills and Competencies
    'hr.skill',
    'hr.employee.skill',
    'hr.skill.type',
    
    # Leaves and Absences
    'hr.leave',
    'hr.leave.type',
    'hr.leave.allocation',
    
    # Attendance and Availability
    'hr.attendance',
    'resource.calendar',
    'resource.calendar.attendance',
    
    # Projects and Tasks
    'project.project',
    'project.task',
    'project.task.type',
    
    # Time tracking
    'account.analytic.line',
    'hr.timesheet',
    
    # Contracts
    'hr.contract',
    
    # Appraisals
    'hr.appraisal',
    
    # Recruitment
    'hr.applicant',
    'hr.recruitment.stage',
]

audit_results = []

print("\nChecking models availability and data...\n")

for model_name in hr_models_to_check:
    try:
        # Check if model exists and is accessible
        model_info = models.execute_kw(
            database, uid, password,
            'ir.model',
            'search_read',
            [[['model', '=', model_name]]],
            {'fields': ['name', 'model'], 'limit': 1}
        )
        
        if model_info:
            # Model exists, check for records
            try:
                record_count = models.execute_kw(
                    database, uid, password,
                    model_name,
                    'search_count',
                    [[]]
                )
                
                status = "✅ Available"
                has_data = record_count > 0
                
                # Get field information for models with data
                fields_info = None
                if has_data:
                    fields_info = models.execute_kw(
                        database, uid, password,
                        model_name,
                        'fields_get',
                        [],
                        {'attributes': ['string', 'type', 'required']}
                    )
                
                audit_results.append({
                    'model': model_name,
                    'status': 'available',
                    'record_count': record_count,
                    'has_data': has_data,
                    'display_name': model_info[0]['name'],
                    'fields': fields_info
                })
                
                data_indicator = f"({record_count} records)" if has_data else "(empty)"
                print(f"{status:<20} {model_name:<40} {data_indicator}")
                
            except Exception as e:
                audit_results.append({
                    'model': model_name,
                    'status': 'exists_no_access',
                    'error': str(e),
                    'display_name': model_info[0]['name']
                })
                print(f"⚠️  No Access        {model_name:<40} (permission denied)")
        else:
            audit_results.append({
                'model': model_name,
                'status': 'not_installed'
            })
            print(f"❌ Not Installed    {model_name}")
            
    except Exception as e:
        audit_results.append({
            'model': model_name,
            'status': 'error',
            'error': str(e)
        })
        print(f"❌ Error           {model_name:<40} ({str(e)[:30]}...)")

# Summary
print("\n" + "=" * 60)
print("AUDIT SUMMARY")
print("=" * 60)

available_with_data = [r for r in audit_results if r.get('has_data', False)]
available_empty = [r for r in audit_results if r.get('status') == 'available' and not r.get('has_data', False)]
not_installed = [r for r in audit_results if r.get('status') == 'not_installed']
no_access = [r for r in audit_results if r.get('status') == 'exists_no_access']

print(f"\n✅ Available with data:  {len(available_with_data)}")
print(f"⚠️  Available but empty:  {len(available_empty)}")
print(f"❌ Not installed:        {len(not_installed)}")
print(f"⚠️  No access:           {len(no_access)}")

# Detailed report for models with data
if available_with_data:
    print("\n" + "=" * 60)
    print("MODELS WITH DATA - DETAILED REPORT")
    print("=" * 60)
    
    for result in available_with_data:
        print(f"\n📊 {result['model']}")
        print(f"   Display Name: {result['display_name']}")
        print(f"   Record Count: {result['record_count']}")
        
        if result.get('fields'):
            # Show important fields only
            important_fields = []
            for field_name, field_info in result['fields'].items():
                if not field_name.startswith('__') and field_info.get('type') in ['char', 'text', 'many2one', 'date', 'datetime', 'integer', 'float', 'boolean']:
                    if field_info.get('required') or field_name in ['name', 'employee_id', 'date', 'state', 'project_id', 'task_id']:
                        important_fields.append({
                            'name': field_name,
                            'label': field_info.get('string', ''),
                            'type': field_info.get('type', ''),
                            'required': field_info.get('required', False)
                        })
            
            if important_fields:
                print(f"   Key Fields ({len(important_fields)}):")
                for field in important_fields[:10]:  # Show first 10
                    req = " (required)" if field['required'] else ""
                    print(f"      - {field['name']}: {field['label']} [{field['type']}]{req}")

# Save audit report
output_dir = Path("data-lake") / "audit"
output_dir.mkdir(parents=True, exist_ok=True)

audit_report = {
    'audit_date': datetime.now().isoformat(),
    'odoo_url': url,
    'database': database,
    'total_models_checked': len(hr_models_to_check),
    'summary': {
        'available_with_data': len(available_with_data),
        'available_empty': len(available_empty),
        'not_installed': len(not_installed),
        'no_access': len(no_access)
    },
    'models': audit_results
}

report_file = output_dir / f"odoo_audit_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
with open(report_file, 'w', encoding='utf-8') as f:
    json.dump(audit_report, f, indent=4, ensure_ascii=False)

print(f"\n📄 Audit report saved: {report_file}")

# Recommendations
print("\n" + "=" * 60)
print("RECOMMENDATIONS")
print("=" * 60)

if available_with_data:
    print("\n✅ The following data can be extracted from Odoo:")
    for result in available_with_data:
        print(f"   - {result['model']} ({result['record_count']} records)")

if available_empty or not_installed:
    print("\n⚠️  The following data should be imported via CSV/Excel:")
    for result in available_empty + not_installed:
        print(f"   - {result['model']}")

print("\n" + "=" * 60)
