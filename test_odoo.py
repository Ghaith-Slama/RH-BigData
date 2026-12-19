
import xmlrpc.client
from getpass import getpass

# Informations de connexion Odoo
url = "http://localhost:8069"
database = "neondb"
username = "admin"

# Demander le mot de passe sans l'afficher
password = getpass("Mot de passe Odoo : ")

# Connexion au service Odoo
common = xmlrpc.client.ServerProxy(
    f"{url}/xmlrpc/2/common"
)

uid = common.authenticate(
    database,
    username,
    password,
    {}
)

if uid:
    print("\nConnexion Odoo réussie !")
    print("Utilisateur ID :", uid)

    # Accès aux données Odoo
    models = xmlrpc.client.ServerProxy(
        f"{url}/xmlrpc/2/object"
    )

    employees = models.execute_kw(
        database,
        uid,
        password,
        "hr.employee",
        "search_read",
        [[]],
        {
            "fields": [
                "name",
                "department_id",
                "job_title"
            ],
            "limit": 10
        }
    )

    print("\nListe des employés :")

    for employee in employees:
        print(employee)

else:
    print("\nÉchec de connexion.")
    print("Vérifie le mot de passe et le nom de la base.")
