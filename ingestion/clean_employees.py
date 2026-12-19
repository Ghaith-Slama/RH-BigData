
import json
import sys
from pathlib import Path
from datetime import datetime, timezone

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from automation.etl_logger import get_etl_logger

# Initialize logger
logger = get_etl_logger('clean_employees')

logger.info("=" * 60)
logger.info("RH-BigData: Employee Data Cleaning")
logger.info("=" * 60)

# Dossiers Raw et Processed
raw_folder = Path("data-lake/raw")
processed_folder = Path("data-lake/processed")
processed_folder.mkdir(parents=True, exist_ok=True)

# Trouver le dernier fichier Raw
logger.info("Finding latest raw employee file...")
files = sorted(raw_folder.glob("employees_*.json"))

if not files:
    logger.error("No raw employee files found")
    raise FileNotFoundError("Aucun fichier Raw trouve")

latest_file = files[-1]
logger.info(f"Processing: {latest_file.name}")

# Lire les données
logger.info("Reading raw data...")
with open(latest_file, "r", encoding="utf-8") as file:
    data = json.load(file)

logger.info(f"Found {len(data.get('employees', []))} employees to clean")

# Helper function to safely normalize string fields
def normalize_string(value):
    """Convert None, False, or other non-string values to empty string before strip"""
    if value is None or value is False:
        return ""
    if isinstance(value, str):
        return value.strip()
    # Convert other types (numbers) to string
    return str(value).strip()

# Nettoyer les employés
logger.info("Cleaning employee data...")
clean_employees = []

for employee in data["employees"]:
    department = employee.get("department_id")

    clean_employee = {
        "id": employee.get("id"),
        "name": normalize_string(employee.get("name")),
        "department_id": department[0] if department else None,
        "department_name": department[1] if department else None,
        "job_title": normalize_string(employee.get("job_title"))
    }

    if clean_employee["id"] and clean_employee["name"]:
        clean_employees.append(clean_employee)

logger.info(f"Cleaned {len(clean_employees)} employees")

# Préparer le fichier final
logger.info("Preparing processed data structure...")

result = {
    "source": "Odoo RH",
    "processing_date": datetime.now(timezone.utc).isoformat(),
    "total_employees": len(clean_employees),
    "employees": clean_employees
}

# Enregistrer les données nettoyées
output_file = processed_folder / "employees_processed.json"

logger.info(f"Saving to {output_file}...")

with open(output_file, "w", encoding="utf-8") as file:
    json.dump(result, file, indent=4, ensure_ascii=False)

logger.info("=" * 60)
logger.info("Nettoyage termine !")
logger.info(f"Employes traites : {len(clean_employees)}")
logger.info(f"Fichier cree : {output_file}")
logger.info("=" * 60)
