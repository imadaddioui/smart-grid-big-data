# Tâche 4 : Orchestration Airflow et tableau de bord (ISSE-03 Smart Grid)

## Chaîne complète
Kafka (`releves`) → Bronze Hudi → Silver Hudi → Gold Hudi (SQL, DataFrames, KMeans) → **export PostgreSQL** → **contrôle qualité** → **dashboard Streamlit**

PostgreSQL (déjà dans le docker-compose) sert de couche de service : le dashboard lit des tables simples, sans Spark.

## Fichiers ajoutés
- `dags/smartgrid_pipeline.py` : DAG Airflow (6 tâches)
- `spark_jobs/export_postgres.py` : copie Silver + Gold (Hudi/MinIO) vers PostgreSQL
- `dashboard/app.py`, `dashboard/requirements.txt` : tableau de bord
- `dashboard/seed_demo.py` : données de démo pour tester le dashboard sans Spark
- `docker-compose.yml` : services `airflow` et `dashboard` ajoutés
- `airflow/Dockerfile`, `spark/Dockerfile` : images personnalisées (paquet `docker`, `numpy`)

## DAG `smartgrid_pipeline`
`verifier_kafka` → `bronze` → `silver` → `gold` → `export_postgres` → `controle_qualite`

| Tâche | Rôle |
|---|---|
| verifier_kafka | Lit les offsets du topic `releves` (échoue si 0 message) |
| bronze / silver / gold | `spark-submit` de `ingestion_hudi.py`, `silver.py`, `gold.py` dans le conteneur `spark` |
| export_postgres | Écrit `silver_releves`, `gold_consommation_quotidienne`, `gold_profils_compteurs`, `gold_anomalies` |
| controle_qualite | Compare les comptages (tables non vides, 1 profil par compteur, Silver ≤ Kafka) et écrit le résultat dans `pipeline_runs` |

- Planification `@daily`, `catchup=False`, 1 relance sur les tâches Spark, 2 sur la vérification Kafka.
- Un échec de n'importe quelle tâche est enregistré dans `pipeline_runs` (visible dans l'onglet Pipeline du dashboard).
- Airflow lance Spark via le socket Docker (conteneur `airflow` en root, `/var/run/docker.sock` monté).

## Démarrage
1. `docker compose up -d --build` (les images `airflow` et `spark` sont construites : `docker` pour Airflow, `numpy` pour MLlib ; attendre 2 à 3 min ensuite)
2. Kafka doit contenir les 6912 relevés (passerelle.py puis simulateur.py, voir `README.md`)
3. Airflow : http://localhost:8080 (`admin` / `admin`) → activer le DAG `smartgrid_pipeline` → **Trigger DAG**
4. Dashboard : http://localhost:8501

Le premier passage est long (téléchargement des packages Ivy, dont `org.postgresql:postgresql:42.7.3`).

## Test du dashboard sans pipeline (données de démo)
```
cd dashboard
pip install -r requirements.txt
python seed_demo.py                 # crée demo.db (SQLite)
set DATABASE_URL=sqlite:///demo.db  # PowerShell : $env:DATABASE_URL="sqlite:///demo.db"
streamlit run app.py
```
Les clusters de démo sont des terciles, pas du KMeans : ne pas utiliser ces chiffres dans le rapport.

## Remarques
- Le pipeline complet a été exécuté avec succès sur Docker : 6 912 messages Kafka, 6 912 lignes Silver, 3 jours / 48 profils / 117 anomalies en Gold.
- Corrections apportées pendant les tests : `org.apache.kafka.tools.GetOffsetShell` (Kafka 3.8), paquets `hadoop-aws` et `aws-java-sdk-bundle` ajoutés à `spark-submit`, `numpy` ajouté à l'image Spark.
- `gold.py` écrit dans `gold/consommation_quotidienne`, `gold/profils_compteurs`, `gold/anomalies`. Les dossiers `gold/daily`, `gold/profiles`, `gold/alerts` vus dans MinIO viennent d'une ancienne version : ils ne sont pas lus.
- Les 48 compteurs de `block_0.csv` sont tous `Std` / `Affluent` : les filtres ACORN et Tarif n'ont qu'une valeur sur ce jeu de données.
- Mots de passe (admin/admin, postgres/password) : valables pour un TP local uniquement.
