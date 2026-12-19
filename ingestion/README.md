# RH-BigData: Additional HR Data Ingestion

## Overview

This module extends the RH-BigData pipeline to ingest comprehensive HR data from multiple sources:
- **Odoo XML-RPC** for existing HR modules
- **CSV Import** for data not available in Odoo

## Data Sources Summary

### ✅ Available in Odoo (Extracted via XML-RPC)

| Data Type | Model | Records | Description |
|-----------|-------|---------|-------------|
| **Employees** | `hr.employee` | 20 | Basic employee information |
| **Departments** | `hr.department` | 8 | Department hierarchy |
| **Jobs** | `hr.job` | 7 | Job positions |
| **Skills** | `hr.skill` | 86 | Available skills catalog |
| **Skill Types** | `hr.skill.type` | 5 | Skill categories |
| **Employee Skills** | `hr.employee.skill` | 87 | Employee-skill assignments with levels |
| **Leaves** | `hr.leave` | 12 | Leave/absence requests |
| **Leave Types** | `hr.leave.type` | 7 | Types of leaves |
| **Leave Allocations** | `hr.leave.allocation` | 17 | Leave day allocations |
| **Attendance** | `hr.attendance` | 12 | Check-in/check-out records |
| **Contracts** | `hr.contract` | 16 | Employment contracts |

### ⚠️ Not Available in Odoo (CSV Templates)

| Data Type | Status | Template | Description |
|-----------|--------|----------|-------------|
| **Projects** | Template | `projects_template.csv` | Project management data |
| **Tasks** | Template | `tasks_template.csv` | Task assignments and tracking |
| **Timesheets** | Not Implemented | - | Module not installed in Odoo |

## Extraction Scripts

### Odoo Data Extraction

#### 1. **audit_odoo_models.py**
Audits available Odoo models and generates a report.

```bash
python ingestion/audit_odoo_models.py
```

**Output:**
- `data-lake/audit/odoo_audit_YYYYMMDD_HHMMSS.json`

#### 2. **export_skills.py**
Extracts skills, skill types, and employee skill assignments.

```bash
python ingestion/export_skills.py
```

**Output:**
- `data-lake/raw/skills_YYYYMMDD_HHMMSS.json`

**Data Structure:**
```json
{
  "skill_types": [...],
  "skills": [...],
  "employee_skills": [
    {
      "employee_id": [id, "Employee Name"],
      "skill_id": [id, "Skill Name"],
      "skill_type_id": [id, "Type Name"],
      "skill_level_id": [id, "Level Name"]
    }
  ]
}
```

#### 3. **export_leaves.py**
Extracts leave types, leave requests, and leave allocations.

```bash
python ingestion/export_leaves.py
```

**Output:**
- `data-lake/raw/leaves_YYYYMMDD_HHMMSS.json`

**Data Structure:**
```json
{
  "leave_types": [...],
  "leaves": [
    {
      "employee_id": [id, "Name"],
      "holiday_status_id": [id, "Leave Type"],
      "date_from": "2026-01-01",
      "date_to": "2026-01-05",
      "number_of_days": 5,
      "state": "validate"
    }
  ],
  "allocations": [...]
}
```

#### 4. **export_attendance.py**
Extracts attendance check-in/check-out records.

```bash
python ingestion/export_attendance.py
```

**Output:**
- `data-lake/raw/attendance_YYYYMMDD_HHMMSS.json`

**Data Structure:**
```json
{
  "attendance": [
    {
      "employee_id": [id, "Name"],
      "check_in": "2026-11-15 08:00:00",
      "check_out": "2026-11-15 17:30:00",
      "worked_hours": 8.5
    }
  ]
}
```

#### 5. **export_contracts.py**
Extracts employee contract information.

```bash
python ingestion/export_contracts.py
```

**Output:**
- `data-lake/raw/contracts_YYYYMMDD_HHMMSS.json`

**Data Structure:**
```json
{
  "contracts": [
    {
      "employee_id": [id, "Name"],
      "job_id": [id, "Job Title"],
      "date_start": "2025-01-01",
      "date_end": null,
      "state": "open",
      "wage": 5000.0
    }
  ]
}
```

## Data Cleaning Scripts

All cleaning scripts read the latest raw file and produce cleaned JSON in `data-lake/processed/`.

### 1. **clean_skills.py**
Cleans and normalizes skills data.

```bash
python ingestion/clean_skills.py
```

**Output:** `data-lake/processed/skills_processed.json`

**Transformations:**
- Splits many2one fields into separate id and name fields
- Removes Odoo metadata fields
- Standardizes field names
- Generates summary statistics

### 2. **clean_leaves.py**
Cleans leave/absence data.

```bash
python ingestion/clean_leaves.py
```

**Output:** `data-lake/processed/leaves_processed.json`

**Transformations:**
- Normalizes date formats
- Splits leave type references
- Calculates statistics by employee

### 3. **clean_attendance.py**
Cleans attendance records.

```bash
python ingestion/clean_attendance.py
```

**Output:** `data-lake/processed/attendance_processed.json`

**Transformations:**
- Extracts employee information
- Calculates total worked hours
- Identifies incomplete attendances

### 4. **clean_contracts.py**
Cleans contract data.

```bash
python ingestion/clean_contracts.py
```

**Output:** `data-lake/processed/contracts_processed.json`

**Transformations:**
- Normalizes contract states
- Extracts department and job information
- Calculates active contract statistics

## CSV Import Scripts

For data not available in Odoo, CSV templates are provided.

### 1. **import_projects_csv.py**
Imports project data from CSV.

```bash
python ingestion/import_projects_csv.py
```

**Template:** `data-lake/templates/projects_template.csv`

**CSV Format:**
```csv
project_id,project_name,start_date,end_date,status,priority,description
1,Website Redesign,2026-01-01,2026-06-30,in_progress,high,Description
```

**To use your own data:**
1. Copy `data-lake/templates/projects_template.csv`
2. Save as `data-lake/imports/projects.csv`
3. Fill with your project data
4. Run the import script

**Output:**
- `data-lake/raw/projects_YYYYMMDD_HHMMSS.json`
- `data-lake/processed/projects_processed.json`

### 2. **import_tasks_csv.py**
Imports task assignment data from CSV.

```bash
python ingestion/import_tasks_csv.py
```

**Template:** `data-lake/templates/tasks_template.csv`

**CSV Format:**
```csv
task_id,task_name,project_id,employee_id,start_date,end_date,estimated_hours,actual_hours,status,priority,description
1,Task Name,1,3,2026-01-01,2026-01-31,40,35,completed,high,Description
```

**Important:** 
- `employee_id` must reference existing employees (1-20)
- `project_id` must reference existing projects

**Output:**
- `data-lake/raw/tasks_YYYYMMDD_HHMMSS.json`
- `data-lake/processed/tasks_processed.json`

## Data Lake Structure

```
data-lake/
├── raw/                    # Raw extracted data (timestamped)
│   ├── employees_*.json
│   ├── skills_*.json
│   ├── leaves_*.json
│   ├── attendance_*.json
│   ├── contracts_*.json
│   ├── projects_*.json
│   └── tasks_*.json
│
├── processed/              # Cleaned and normalized data
│   ├── employees_processed.json
│   ├── skills_processed.json
│   ├── leaves_processed.json
│   ├── attendance_processed.json
│   ├── contracts_processed.json
│   ├── projects_processed.json
│   └── tasks_processed.json
│
├── analytics/              # PySpark analysis results
│   └── employees_by_department.csv
│
├── audit/                  # Odoo model audit reports
│   └── odoo_audit_*.json
│
├── templates/              # CSV templates for manual import
│   ├── projects_template.csv
│   └── tasks_template.csv
│
└── imports/                # User-provided CSV files (optional)
    ├── projects.csv
    └── tasks.csv
```

## Complete Ingestion Workflow

### For Odoo Data:

```bash
# 1. Extract from Odoo
python ingestion/export_skills.py
python ingestion/export_leaves.py
python ingestion/export_attendance.py
python ingestion/export_contracts.py

# 2. Clean and process
python ingestion/clean_skills.py
python ingestion/clean_leaves.py
python ingestion/clean_attendance.py
python ingestion/clean_contracts.py
```

### For CSV Data:

```bash
# 1. Prepare your CSV files (optional)
# Copy templates and fill with real data in data-lake/imports/

# 2. Import (uses templates if no custom data)
python ingestion/import_projects_csv.py
python ingestion/import_tasks_csv.py
```

## Data Statistics (Current State)

### Odoo Data (Real) - Phase 3 Extraction
- **Total records extracted:** 164
- **Employees:** 20
- **Skills:** 86 skills, 5 categories, 87 assignments
- **Leaves:** 12 requests, 17 allocations, 7 types
- **Attendance:** 12 records, 2 employees, 75.36 hours worked
- **Contracts:** 16 contracts, 14 employees, 5 active

### Phase 4 Analytics
- **Records analyzed:** 147 (excluding 17 leave allocations)
- Leave allocations were extracted but not used in analytics (focused on leave requests only)

### CSV Data (Template)
- **Projects:** 4 (3 active, 1 completed) - ⚠️ TEMPLATE DATA
- **Tasks:** 10 (3 completed, 3 in progress, 4 not started) - ⚠️ TEMPLATE DATA

## Employee ID References

All data maintains employee ID traceability:
- Employee IDs: 1-20 (from Odoo `hr.employee`)
- All extracted data links back to these employee IDs
- CSV imports must use valid employee IDs

## Data Quality Rules

1. **Traceability:** All records maintain source and extraction timestamp
2. **Employee References:** Employee IDs validated against existing Odoo employees
3. **Date Formats:** ISO 8601 format (YYYY-MM-DD or YYYY-MM-DD HH:MM:SS)
4. **No Data Invention:** Real data from Odoo, clear templates for missing data
5. **Template Warning:** CSV imports clearly marked as template/placeholder data

## Next Steps

This data ingestion phase prepares all HR data for:
1. **Advanced PySpark Analytics** - Complex KPIs and insights
2. **Data Warehouse Loading** - Extend warehouse schema
3. **Workload Analysis** - Capacity planning and optimization
4. **Skills Matching** - Workforce capability analysis
5. **Dashboard Development** - Interactive visualizations

## Troubleshooting

### Odoo Connection Issues
- Verify Odoo is running: `http://localhost:8069`
- Check credentials in extraction scripts
- Ensure required Odoo modules are installed

### Missing Data
- Run `audit_odoo_models.py` to see available data
- Check if Odoo modules are installed (e.g., hr_skills, hr_attendance)
- Use CSV templates for unavailable data

### CSV Import Issues
- Verify CSV format matches template
- Check employee IDs are valid (1-20)
- Ensure proper encoding (UTF-8)
- Check date formats (YYYY-MM-DD)
