# RH-BigData: Advanced PySpark Analytics & HR KPIs

## Overview

This module implements comprehensive HR analytics using **PySpark** on **real, dynamically extracted Odoo data**. All analytics strictly exclude synthetic/template data to meet academic requirements.

## Data Sources (All Real Odoo Data)

| Dataset | Source | Records | Coverage | Status |
|---------|--------|---------|----------|--------|
| **Employees** | Odoo `hr.employee` | 20 | 100% | ✅ Real |
| **Skills** | Odoo `hr.skill`, `hr.employee.skill` | 87 assignments | 90% (18/20 employees) | ✅ Real |
| **Leaves** | Odoo `hr.leave` | 12 requests | 30% (6/20 employees) | ✅ Real |
| **Attendance** | Odoo `hr.attendance` | 12 records | 10% (2/20 employees) | ✅ Real, Limited |
| **Contracts** | Odoo `hr.contract` | 16 contracts | 70% (14/20 employees) | ✅ Real |

**Note:** 17 leave allocations were extracted from Odoo but excluded from analytics (focused on leave requests only).

### Data Excluded

- ❌ **Projects** - Template data (`is_template_data: true`)
- ❌ **Tasks** - Template data (`is_template_data: true`)

## Scripts

### 1. `advanced_hr_analytics.py` - Main Analytics Engine

Comprehensive PySpark-based HR analytics covering 12 KPI categories.

**Execution:**
```bash
python spark/advanced_hr_analytics.py
```

**Features:**
- ✅ Validates all datasets before processing (blocks template data)
- ✅ Uses PySpark for scalable data processing and aggregations
- ✅ Exports to CSV using Pandas via `.toPandas().to_csv()` method
- ✅ Generates 13 analytical outputs (12 CSV + 1 JSON summary)
- ✅ Handles missing values safely
- ✅ Documents data quality limitations

**Technical Methodology:**
- **Aggregations & Calculations:** All performed using PySpark DataFrame operations
- **CSV Export:** PySpark DataFrames converted to Pandas via `.toPandas()`, then exported using `.to_csv()`
- **JSON Export:** Python native `json.dump()` for summary statistics

### 2. `validate_analytics.py` - Validation Script

Verifies analytics accuracy against source data.

**Execution:**
```bash
python spark/validate_analytics.py
```

**Validates:**
- ✅ Employee counts match source
- ✅ Skills counts match source
- ✅ Leave calculations accurate
- ✅ Attendance calculations accurate
- ✅ Contract counts match source
- ✅ All output files present
- ✅ No template data contamination
- ✅ Odoo source verification

## KPIs & Formulas

### KPI 1: Employee Distribution by Department

**Formula:**
```
Employees per Department = COUNT(employees) GROUP BY department_name
```

**Output:** `1_employees_by_department.csv`

**Metrics:**
- Total departments: 8
- Largest department: Management / Research & Development (7 employees, 35%)
- Employees per department: 1-7 range

**Business Insight:** R&D is the largest department, indicating technology focus.

---

### KPI 2: Employee Distribution by Job Title

**Formula:**
```
Employees per Job = COUNT(employees) GROUP BY job_title
```

**Output:** `2_employees_by_job_title.csv`

**Metrics:**
- Total job titles: 6
- Most common: Experienced Developer (9 employees, 45%)
- Job diversity: 6 distinct roles

**Business Insight:** Heavy concentration in development roles (45%), suggesting tech-focused organization.

---

### KPI 3: Skills Distribution by Type

**Formula:**
```
Skills by Type = COUNT(DISTINCT skill_id), COUNT(*) GROUP BY skill_type_name
```

**Output:** `3_skills_by_type.csv`

**Metrics:**
- Total skill types: 3 (Languages, Programming Languages, Marketing)
- Top category: Marketing (41 assignments, 47%)
- Unique skills: 23 total

**Business Insight:** Strong marketing skill coverage across workforce.

---

### KPI 4: Skills per Employee

**Formula:**
```
Skills per Employee = COUNT(skills) GROUP BY employee_id
Average Skills = AVG(skill_count)
Skills Coverage = (Employees with Skills / Total Employees) * 100
```

**Output:** `4_skills_per_employee.csv`

**Metrics:**
- **Average skills per employee with documented skills:** 4.83 (18 employees)
- **Average skills per employee (all employees):** 4.35 (20 employees, including 2 with no documented skills)
- **Skills coverage:** 90% (18/20 employees)
- **Range:** 2-9 skills per employee
- **Top skilled:** Paul Williams, Tina Williamson (9 skills each)

**Business Insight:** High skills documentation rate (90%), good average skills diversity.

---

### KPI 5: Skills Gap Analysis by Department

**Formula:**
```
Skills by Department = 
  COUNT(DISTINCT employee_id), COUNT(*) 
  GROUP BY department_name, skill_type_name
```

**Output:** `5_skills_by_department.csv`

**Metrics:**
- R&D department: Strongest in marketing (16 assignments), programming (10)
- Professional Services: Balanced marketing (5) and programming (4)
- Sales: Language-focused (3 assignments)

**Business Insight:** Identifies skill distribution and potential gaps by department.

---

### KPI 6: Leave Requests by Type

**Formula:**
```
Leaves by Type = COUNT(*), SUM(days), AVG(days) GROUP BY leave_type
```

**Output:** `6_leaves_by_type.csv`

**Metrics:**
- **Total leave requests:** 12
- **Total leave days:** 39 days
- **Most used:** Sick Time Off (7 requests, 58%)
- **Average per request:**
  - Sick Time Off: 2.43 days
  - Paid Time Off: 4.75 days
  - Compensatory Days: 3.0 days

**Business Insight:** Sick leave dominates usage, suggesting potential health or burnout concerns.

---

### KPI 7: Leave Requests by Status

**Formula:**
```
Leaves by Status = COUNT(*), SUM(days) GROUP BY status
```

**Output:** `7_leaves_by_status.csv`

**Metrics:**
- **Validated (status = validate):** 10 requests (83% fully validated, 10/12), 33 days
- **Pending validation (status = validate1):** 1 request
- **Confirmed (status = confirm):** 1 request

**Business Insight:** 83% of leave requests are fully validated (status = validate), indicating efficient leave management process.

---

### KPI 8: Leave Patterns by Employee

**Formula:**
```
Leaves per Employee = 
  COUNT(*), SUM(days), AVG(days) GROUP BY employee_id
```

**Output:** `8_leaves_by_employee.csv`

**Metrics:**
- **Employees with leaves:** 6/20 (30%)
- **Average requests per employee:** 2.0
- **Total days range:** 2-9 days per employee
- **Top user:** Sharlene Rhodes (9 days)

**Business Insight:** Limited leave usage (30% of workforce), potential under-utilization of benefits.

---

### KPI 9: Attendance & Worked Hours Analysis

**Formula:**
```
Attendance by Employee = 
  COUNT(*), SUM(worked_hours), AVG(worked_hours) GROUP BY employee_id
```

**Output:** `9_attendance_by_employee.csv`

**Metrics:**
- **⚠️ WARNING:** Limited coverage (2/20 employees, 10%)
- **Total worked hours:** 75.36 hours (tracked employees only)
- **Average hours per day:**
  - Marc Demo: 6.62 hours/day (10 records)
  - Mitchell Admin: 4.56 hours/day (2 records)

**Business Insight:** Insufficient data for workforce-wide conclusions. Only 2 employees tracked.

**Data Quality Note:** This KPI has very limited applicability due to low attendance tracking adoption (10%).

---

### KPI 10: Contract Status Distribution

**Formula:**
```
Contracts by Status = COUNT(*), AVG(wage) GROUP BY contract_status
```

**Output:** `10_contracts_by_status.csv`

**Metrics:**
- **Total contracts:** 16
- **Active contracts (status = open):** 5 contracts (31%, 5/16)
- **Employee contract coverage:** 70% (14/20 employees have contracts)
- **Closed:** 5 contracts
- **Draft:** 4 contracts
- **Cancelled:** 2 contracts
- **Average wages by status:**
  - Open: 4,620
  - Close: 4,478
  - Draft: 3,487.5

**Business Insight:** 31% of contracts are active (5/16), while 70% of employees (14/20) have contract records.

---

### KPI 11: Salary Analysis by Department

**Formula:**
```
Salary by Department (Active Contracts Only) = 
  COUNT(*), SUM(wage), AVG(wage) 
  GROUP BY department_name
  WHERE contract_status = 'open'
```

**Output:** `11_salary_by_department.csv`

**Metrics:**
- **Active contracts:** 5
- **Total active wages:** 23,100
- **Average active wage:** 4,620
- **By department:**
  - Management: 5,500 avg (1 contract)
  - R&D USA: 4,500 avg (1 contract)
  - R&D: 4,366.67 avg (3 contracts)

**Business Insight:** Management has highest average wage, R&D has most active contracts.

---

### KPI 12: Cross-Dataset HR Indicators

**Formula:**
```
Coverage Percentage = (Employees with Data / Total Employees) * 100
```

**Output:** `12_cross_dataset_indicators.json`

**Metrics:**
- **Total Employees:** 20
- **Contract Coverage:** 70% (14/20)
- **Skills Coverage:** 90% (18/20)
- **Leave Usage:** 30% (6/20)
- **Attendance Tracking:** 10% (2/20)

**Business Insight:**
- ✅ Excellent skills documentation (90%)
- ✅ Good contract coverage (70%)
- ⚠️ Low leave usage may indicate benefit under-utilization
- ❌ Poor attendance tracking adoption (10%)

---

## Output Files

All analytical outputs are saved in `data-lake/analytics/advanced/`:

| File | Type | Description |
|------|------|-------------|
| `00_KPI_SUMMARY.json` | JSON | Comprehensive KPI summary with all metrics |
| `1_employees_by_department.csv` | CSV | Employee distribution by department |
| `2_employees_by_job_title.csv` | CSV | Employee distribution by job title |
| `3_skills_by_type.csv` | CSV | Skills distribution by type |
| `4_skills_per_employee.csv` | CSV | Skills count per employee |
| `5_skills_by_department.csv` | CSV | Skills gap analysis by department |
| `6_leaves_by_type.csv` | CSV | Leave requests by type |
| `7_leaves_by_status.csv` | CSV | Leave requests by status |
| `8_leaves_by_employee.csv` | CSV | Leave patterns by employee |
| `9_attendance_by_employee.csv` | CSV | Attendance and worked hours |
| `10_contracts_by_status.csv` | CSV | Contract status distribution |
| `11_salary_by_department.csv` | CSV | Salary analysis by department |
| `12_cross_dataset_indicators.json` | JSON | Cross-dataset coverage metrics |

## Data Quality & Limitations

### Record Totals

- **Phase 3 (Extraction):** 164 records extracted from Odoo, including:
  - 20 employees
  - 87 employee-skill assignments
  - 12 leave requests
  - 17 leave allocations
  - 12 attendance records
  - 16 contracts

- **Phase 4 (Analytics):** 147 records used in analytics (excluding 17 leave allocations)

**Note:** Leave allocations were extracted but not included in analytics, which focuses on leave requests.

### Strengths ✅

1. **Real Odoo Data:** All data dynamically extracted from Odoo (no synthetic data)
2. **Employee ID Integrity:** All IDs reference actual Odoo employees
3. **High Skills Coverage:** 90% of employees have documented skills
4. **Validated Calculations:** All KPIs verified against source data
5. **Template Data Excluded:** Projects and tasks correctly filtered out

### Limitations ⚠️

1. **Limited Attendance Coverage (10%)**
   - Only 2 out of 20 employees tracked
   - Insufficient for workforce-wide conclusions
   - Attendance KPIs marked with data quality warning

2. **Moderate Leave Usage (30%)**
   - Only 6 employees have leave requests
   - May not represent full workforce leave patterns
   - Could indicate benefit under-utilization

3. **No Project/Task Analytics**
   - Odoo project modules not installed
   - Template data correctly excluded from analytics
   - Cannot perform project-based workload analysis

4. **Manual Extraction**
   - Data extraction is manually triggered
   - Not automatically synchronized with Odoo
   - Requires periodic re-execution for updated insights

### Data Quality Safeguards

✅ **Pre-validation:** All datasets checked for `is_template_data` flag  
✅ **Source verification:** Confirms Odoo as data source  
✅ **Count validation:** Verifies record counts match source  
✅ **Relationship validation:** Ensures employee ID integrity  
✅ **Null handling:** Safe handling of missing values  
✅ **Warning labels:** KPIs with limited data clearly marked  

## Reproducibility

### Prerequisites

```bash
# Required packages
pip install pyspark
pip install pandas
```

### Run Complete Analytics

```bash
# Execute analytics
python spark/advanced_hr_analytics.py

# Validate results
python spark/validate_analytics.py
```

### Expected Output

- 13 files in `data-lake/analytics/advanced/`
- All validations pass
- No template data contamination warnings

## Academic Compliance

✅ **Dynamic Data Requirement:** All data from live Odoo database  
✅ **No Synthetic Data:** Template data automatically blocked  
✅ **Reproducible:** Can be re-run to get fresh data  
✅ **Documented Limitations:** Data quality issues clearly stated  
✅ **Formula Transparency:** All KPI calculations documented  

## Next Steps

Phase 4 (Analytics) is **complete**. Next phases:

1. ⏳ **Data Warehouse Extension** - Load analytics results into warehouse
2. ⏳ **Interactive Dashboard** - Visualize KPIs
3. ⏳ **Workload Analysis** - (Requires real project data)
4. ⏳ **Automation** - Scheduled analytics refresh

---

**Generated:** Phase 4 - Advanced PySpark Analytics & HR KPIs  
**Status:** ✅ Complete and Validated  
**Data Source:** Odoo HR (Real, Dynamic Data)
