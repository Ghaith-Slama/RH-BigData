
import sys
import requests

from db_connection import DatabaseConnection

ES_URL = "http://localhost:9200"
INDEX = "rh-analytics-employees"

QUERY = """
SELECT
    e.employee_id,
    e.employee_name,
    COALESCE(d.department_name, 'Non renseigne') AS department,
    COALESCE(j.job_title, 'Non renseigne') AS job_title,
    e.is_current,
    e.valid_from
FROM dim_employees e
LEFT JOIN dim_departments d
    ON e.department_key = d.department_key
LEFT JOIN dim_jobs j
    ON e.job_key = j.job_key
WHERE e.is_current = TRUE
ORDER BY e.employee_id
"""


def main():
    apply_changes = "--apply" in sys.argv

    # 1. Read PostgreSQL
    db = DatabaseConnection()
    conn = db.get_connection()

    try:
        cursor = conn.cursor()
        cursor.execute(QUERY)
        rows = cursor.fetchall()
        cursor.close()
    finally:
        conn.close()

    if not rows:
        raise RuntimeError("No employees found. Synchronization stopped.")

    employees = []
    for row in rows:
        employees.append({
            "employee_id": row[0],
            "employee_name": row[1],
            "department": row[2],
            "job_title": row[3],
            "is_current": row[4],
            "valid_from": row[5].isoformat() if row[5] else None,
            "source_system": "Odoo 17"
        })

    # 2. Check existing Elasticsearch index
    index_url = f"{ES_URL}/{INDEX}"

    check = requests.head(index_url, timeout=10)
    if check.status_code != 200:
        raise RuntimeError(
            f"Index {INDEX} does not exist or is inaccessible. "
            f"HTTP {check.status_code}. No changes made."
        )

    count_response = requests.get(
        f"{index_url}/_count", timeout=10
    )
    count_response.raise_for_status()
    old_count = count_response.json()["count"]

    print("PostgreSQL employees:", len(employees))
    print("Elasticsearch documents before:", old_count)

    if len(employees) < old_count:
        raise RuntimeError(
            "PostgreSQL has fewer employees than Elasticsearch. "
            "Safety stop: no documents were changed."
        )

    # 3. Dry-run by default
    if not apply_changes:
        print("DRY-RUN: no data was written.")
        print("Example document:")
        print(employees[0])
        print("To apply synchronization, run with --apply.")
        return

    # 4. Prepare Elasticsearch bulk upserts
    lines = []
    for employee in employees:
        doc_id = str(employee["employee_id"])
        lines.append(
            '{"index":{"_index":"' + INDEX +
            '","_id":"' + doc_id + '"}}'
        )
        import json
        lines.append(json.dumps(employee, ensure_ascii=False))

    payload = "\n".join(lines) + "\n"

    # 5. Update existing IDs or insert new employees
    bulk_response = requests.post(
        f"{ES_URL}/_bulk?refresh=wait_for",
        data=payload.encode("utf-8"),
        headers={"Content-Type": "application/x-ndjson"},
        timeout=60
    )
    bulk_response.raise_for_status()

    result = bulk_response.json()
    if result.get("errors"):
        raise RuntimeError(
            "Elasticsearch reported bulk errors. Check the response."
        )

    # 6. Verify final count
    final_response = requests.get(
        f"{index_url}/_count", timeout=10
    )
    final_response.raise_for_status()
    final_count = final_response.json()["count"]

    print("Indexed employees:", len(employees))
    print("Elasticsearch documents after:", final_count)
    print("Synchronization completed successfully.")


if __name__ == "__main__":
    main()
