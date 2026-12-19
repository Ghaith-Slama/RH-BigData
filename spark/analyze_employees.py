
from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, col, count
from pathlib import Path
import csv

# 1. Demarrer Spark
spark = SparkSession.builder \
    .appName("RH-BigData-Analysis") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Spark demarre avec succes !")

# 2. Lire les donnees nettoyees
file_path = "data-lake/processed/employees_processed.json"

df = spark.read.option("multiline", "true").json(file_path)

# 3. Extraire les employes
employees_df = df.select(
    explode(col("employees")).alias("employee")
).select("employee.*")

# 4. Calculer les statistiques avec Spark
department_stats = employees_df.groupBy(
    "department_name"
).agg(
    count("*").alias("total_employees")
).orderBy(
    col("total_employees").desc()
)

print("\nStatistiques par departement :")
department_stats.show(truncate=False)

# 5. Exporter les resultats en CSV avec Python
output_folder = Path("data-lake/analytics")
output_folder.mkdir(parents=True, exist_ok=True)

output_file = output_folder / "employees_by_department.csv"

rows = department_stats.collect()

with open(output_file, "w", newline="", encoding="utf-8-sig") as file:
    writer = csv.writer(file)
    writer.writerow(["department_name", "total_employees"])

    for row in rows:
        writer.writerow([
            row["department_name"],
            row["total_employees"]
        ])

print("\nExport CSV termine !")
print("Fichier cree :", output_file)

# 6. Arreter Spark
spark.stop()
print("Analyse terminee !")
