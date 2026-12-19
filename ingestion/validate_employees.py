
import json
from pathlib import Path

# Dossier contenant les fichiers JSON
raw_folder = Path("data-lake/raw")

# Récupérer le dernier fichier extrait
files = sorted(raw_folder.glob("employees_*.json"))

if not files:
    print("Aucun fichier trouve !")
    exit()

latest_file = files[-1]

# Lire le fichier JSON
with open(latest_file, "r", encoding="utf-8") as file:
    data = json.load(file)

employees = data["employees"]

print("Validation des donnees")
print("----------------------")
print("Fichier :", latest_file.name)
print("Nombre d'employes :", len(employees))

# Vérifier les données
for employee in employees:
    if not employee.get("name"):
        print("Employe sans nom :", employee.get("id"))

print("Validation terminee !")
