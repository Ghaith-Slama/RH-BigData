# RH-BigData: PostgreSQL Data Warehouse

## Vue d'ensemble

Le Data Warehouse PostgreSQL est un entrepôt de données dimensionnel conçu pour l'analyse RH. Il implémente un modèle en étoile (star schema) avec des dimensions et une table de faits pour permettre des analyses historiques et des rapports avancés.

## Architecture

### Modèle Dimensionnel (Star Schema)

```
                    ┌─────────────────┐
                    │  dim_jobs       │
                    │  (Job Titles)   │
                    └────────┬────────┘
                             │
                             │
    ┌─────────────────┐     │     ┌─────────────────┐
    │ dim_departments │     │     │ dim_employees   │
    │  (Departments)  │─────┼─────│   (Employees)   │
    └────────┬────────┘     │     └────────┬────────┘
             │              │              │
             │              ▼              │
             │      ┌──────────────┐      │
             └─────▶│fact_employees│◀─────┘
                    │  (Snapshots) │
                    └──────────────┘
```

### Tables du Warehouse

#### 1. `dim_departments` - Dimension des Départements
Stocke les informations sur les départements avec support pour les hiérarchies.

**Champs principaux:**
- `department_key` (PK) - Clé de substitution
- `department_id` - ID Odoo du département
- `department_name` - Nom complet du département
- `department_path` - Chemin hiérarchique
- `department_level` - Niveau dans la hiérarchie
- `parent_department` - Département parent
- `is_current` - Enregistrement actuel (SCD Type 2)
- `valid_from`, `valid_to` - Période de validité

**Caractéristiques:**
- SCD Type 2 (Slowly Changing Dimension)
- Historisation complète des changements
- Support pour hiérarchies multi-niveaux

#### 2. `dim_jobs` - Dimension des Postes
Catalogue des titres de poste avec catégorisation automatique.

**Champs principaux:**
- `job_key` (PK) - Clé de substitution
- `job_title` - Titre du poste (UNIQUE)
- `job_category` - Catégorie automatique

**Catégories:**
- Management
- Development
- Consulting
- Sales & Marketing
- Leadership
- Other

#### 3. `dim_employees` - Dimension des Employés
Informations sur les employés avec historique des changements.

**Champs principaux:**
- `employee_key` (PK) - Clé de substitution
- `employee_id` - ID Odoo de l'employé
- `employee_name` - Nom complet
- `department_key` (FK) - Référence au département
- `job_key` (FK) - Référence au poste
- `is_current` - Enregistrement actuel (SCD Type 2)
- `valid_from`, `valid_to` - Période de validité

**Caractéristiques:**
- SCD Type 2 pour tracker les changements de département/poste
- Un employé peut avoir plusieurs enregistrements (historique)
- Seul l'enregistrement avec `is_current = TRUE` est actif

#### 4. `fact_employees` - Table de Faits
Snapshots quotidiens des employés pour analyses temporelles.

**Champs principaux:**
- `fact_key` (PK) - Clé de substitution
- `employee_key` (FK) - Référence à l'employé
- `department_key` (FK) - Référence au département
- `job_key` (FK) - Référence au poste
- `snapshot_date` - Date du snapshot
- `is_active` - Statut actif

**Caractéristiques:**
- Un enregistrement par employé par jour
- Permet les analyses de tendances
- UNIQUE constraint sur (employee_key, snapshot_date)

#### 5. `etl_metadata` - Métadonnées ETL
Suivi des exécutions ETL pour audit et monitoring.

**Champs principaux:**
- `etl_id` (PK) - Identifiant unique
- `etl_process` - Nom du processus
- `source_file` - Fichier source
- `records_processed` - Nombre d'enregistrements traités
- `records_inserted` - Nombre d'insertions
- `records_updated` - Nombre de mises à jour
- `status` - SUCCESS / FAILED / RUNNING
- `started_at`, `completed_at` - Horodatage

## Scripts

### 1. `db_connection.py` - Module de Connexion
Gère les connexions sécurisées à PostgreSQL via variables d'environnement.

**Utilisation:**
```python
from warehouse.db_connection import get_db_connection

conn = get_db_connection()
cursor = conn.cursor()
# ... votre code SQL ...
conn.close()
```

**Test:**
```bash
python warehouse/db_connection.py
```

### 2. `create_schema.py` - Création du Schéma
Crée toutes les tables, index et contraintes du warehouse.

**Exécution:**
```bash
python warehouse/create_schema.py
```

**Résultat:**
- 5 tables créées
- Indexes pour performance
- Contraintes de clés étrangères
- Contraintes UNIQUE pour éviter les duplicatas

### 3. `load_employees.py` - Processus ETL
Charge les données depuis le Data Lake vers le warehouse.

**Exécution:**
```bash
python warehouse/load_employees.py
```

**Fonctionnalités:**
- Lecture depuis `data-lake/processed/employees_processed.json`
- Détection automatique des changements
- SCD Type 2 pour dimensions
- Prévention des duplicatas
- Logging dans `etl_metadata`
- Gestion des erreurs avec rollback

**Flux ETL:**
1. Lecture du JSON
2. Pour chaque employé:
   - Charger/mettre à jour le département
   - Charger/mettre à jour le poste
   - Charger/mettre à jour l'employé
   - Créer/mettre à jour le fait
3. Commit de la transaction
4. Log dans etl_metadata

### 4. `validate_warehouse.py` - Validation
Exécute des contrôles complets sur l'intégrité des données.

**Exécution:**
```bash
python warehouse/validate_warehouse.py
```

**Validations:**
1. Existence des tables
2. Comptage des enregistrements
3. Intégrité référentielle
4. Détection des duplicatas
5. Qualité des données
6. Historique ETL
7. Échantillons de données
8. Statistiques par département

### 5. `query_examples.py` - Exemples de Requêtes
Démontre des requêtes analytiques sur le warehouse.

**Exécution:**
```bash
python warehouse/query_examples.py
```

**Requêtes incluses:**
- Employés par catégorie de poste
- Distribution des niveaux hiérarchiques
- Liste complète des employés
- Distribution des titres de poste
- Snapshots de la table de faits

## Configuration

### Variables d'Environnement (.env)

```env
DB_HOST=localhost
DB_PORT=5433
DB_NAME=rh_warehouse
DB_USER=rh_admin
DB_PASSWORD=rh_warehouse_2026
```

**Sécurité:**
- Le fichier `.env` contient les credentials (ne pas commiter!)
- `.env.example` fournit un template
- `.gitignore` protège `.env`

### Dépendances

```txt
psycopg2-binary==2.9.13    # Driver PostgreSQL
python-dotenv==1.2.4       # Variables d'environnement
tabulate==0.10.0           # Affichage formaté
```

**Installation:**
```bash
pip install -r requirements.txt
```

## Utilisation

### Workflow Complet

1. **Démarrer PostgreSQL:**
   ```bash
   docker run -d --name rh-warehouse-db \
     -e POSTGRES_DB=rh_warehouse \
     -e POSTGRES_USER=rh_admin \
     -e POSTGRES_PASSWORD=rh_warehouse_2026 \
     -p 5433:5432 postgres:16-alpine
   ```

2. **Tester la connexion:**
   ```bash
   python warehouse/db_connection.py
   ```

3. **Créer le schéma (une seule fois):**
   ```bash
   python warehouse/create_schema.py
   ```

4. **Charger les données:**
   ```bash
   python warehouse/load_employees.py
   ```

5. **Valider le warehouse:**
   ```bash
   python warehouse/validate_warehouse.py
   ```

6. **Exécuter des requêtes analytiques:**
   ```bash
   python warehouse/query_examples.py
   ```

### ETL Répétable

Le processus ETL peut être exécuté plusieurs fois sans créer de duplicatas:

- **Première exécution:** Insertion de nouveaux enregistrements
- **Exécutions suivantes:** Mise à jour des snapshots existants
- **Changements détectés:** Création de nouveaux enregistrements avec SCD Type 2

## Statistiques Actuelles

### Contenu du Warehouse

- **Départements actifs:** 8
- **Titres de poste:** 6
- **Employés actifs:** 20
- **Enregistrements de faits:** 20
- **ETL réussis:** 2+

### Distribution

**Par catégorie de poste:**
- Development: 9 employés (45%)
- Management: 5 employés (25%)
- Consulting: 5 employés (25%)
- Leadership: 1 employé (5%)

**Par département:**
- Management / Research & Development: 7 employés
- Management / Professional Services: 4 employés
- Management / Sales: 3 employés
- Autres: 6 employés

## Requêtes SQL Utiles

### Compter les employés actifs
```sql
SELECT COUNT(*) 
FROM dim_employees 
WHERE is_current = TRUE;
```

### Employés par département
```sql
SELECT d.department_name, COUNT(e.employee_key) as total
FROM dim_departments d
LEFT JOIN dim_employees e ON d.department_key = e.department_key 
  AND e.is_current = TRUE
WHERE d.is_current = TRUE
GROUP BY d.department_name
ORDER BY total DESC;
```

### Historique d'un employé
```sql
SELECT 
  employee_name,
  department_name,
  job_title,
  valid_from,
  valid_to,
  is_current
FROM dim_employees e
JOIN dim_departments d ON e.department_key = d.department_key
JOIN dim_jobs j ON e.job_key = j.job_key
WHERE e.employee_id = 1
ORDER BY valid_from DESC;
```

### Snapshot à une date donnée
```sql
SELECT 
  e.employee_name,
  d.department_name,
  j.job_title
FROM fact_employees f
JOIN dim_employees e ON f.employee_key = e.employee_key
JOIN dim_departments d ON f.department_key = d.department_key
JOIN dim_jobs j ON f.job_key = j.job_key
WHERE f.snapshot_date = '2026-11-19'
  AND f.is_active = TRUE;
```

## Maintenance

### Backup
```bash
docker exec rh-warehouse-db pg_dump -U rh_admin rh_warehouse > backup.sql
```

### Restore
```bash
docker exec -i rh-warehouse-db psql -U rh_admin rh_warehouse < backup.sql
```

### Nettoyage (ATTENTION!)
```bash
python -c "from warehouse.db_connection import get_db_connection; 
conn = get_db_connection(); 
cursor = conn.cursor(); 
cursor.execute('DROP TABLE IF EXISTS fact_employees, dim_employees, dim_jobs, dim_departments, etl_metadata CASCADE;'); 
conn.commit(); 
conn.close(); 
print('Tables supprimées')"
```

## Évolutions Futures

### Prochaines Fonctionnalités
1. ✅ Data Warehouse PostgreSQL (COMPLÉTÉ)
2. ⏳ Données RH additionnelles (absences, compétences, projets)
3. ⏳ Analytics avancées avec PySpark
4. ⏳ KPIs RH et métriques
5. ⏳ Analyse de charge de travail
6. ⏳ Matching compétences/besoins
7. ⏳ Dashboard interactif
8. ⏳ Automatisation et scheduling

### Améliorations Potentielles
- Partitionnement de la table de faits par date
- Vues matérialisées pour performance
- Procédures stockées pour ETL
- Triggers pour audit automatique
- CDC (Change Data Capture) pour temps réel

## Support

Pour toute question ou problème:
1. Vérifier que PostgreSQL est démarré
2. Vérifier les variables dans `.env`
3. Consulter les logs dans `etl_metadata`
4. Exécuter `validate_warehouse.py` pour diagnostiquer

## Auteur

RH-BigData Academic Project - Data Warehouse Module
