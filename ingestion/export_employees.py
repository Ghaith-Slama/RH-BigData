
import xmlrpc.client
import json
import sys
from pathlib import Path
from datetime import datetime, timezone

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from ingestion.odoo_connection import get_odoo_connection
from automation.etl_logger import get_etl_logger

# Initialize logger
logger = get_etl_logger('export_employees')

logger.info("=" * 60)
logger.info("RH-BigData: Employee Data Extraction")
logger.info("=" * 60)

# Connect to Odoo using centralized configuration
logger.info("Connecting to Odoo...")
try:
    models, database, uid, password = get_odoo_connection()
    logger.info("Connexion Odoo reussie !")
except Exception as e:
    logger.error(f"Failed to connect to Odoo: {e}", exc_info=True)
    raise

# 4. Acces aux donnees RH
logger.info("Extracting employee data from Odoo...")

employees = models.execute_kw(
    database,
    uid,
    password,
    "hr.employee",
    "search_read",
    [[]],
    {
        "fields": [
            "id",
            "name",
            "department_id",
            "job_title"
        ],
        "limit": 1000,
        "order": "id asc"
    }
)

logger.info(f"Retrieved {len(employees)} employees")

# 5. Preparation des donnees
logger.info("Preparing data structure...")

data = {
    "source": "Odoo RH",
    "database": database,
    "model": "hr.employee",
    "extracted_at": datetime.now(timezone.utc).isoformat(),
    "total_employees": len(employees),
    "employees": employees
}

# 6. Creation du dossier Data Lake
output_dir = Path("data-lake") / "raw"
output_dir.mkdir(parents=True, exist_ok=True)

# 7. Creation d'un fichier JSON avec date et heure
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

output_file = output_dir / f"employees_{timestamp}.json"

# 8. Sauvegarde des donnees
logger.info(f"Saving data to {output_file}...")

with open(output_file, "w", encoding="utf-8") as file:
    json.dump(data, file, ensure_ascii=False, indent=4)

logger.info("=" * 60)
logger.info("Extraction terminee !")
logger.info(f"Nombre d'employes : {len(employees)}")
logger.info(f"Fichier cree : {output_file}")
logger.info("=" * 60)
