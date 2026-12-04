# Réseau électrique intelligent — Smart Grid (Big Data)

Projet de groupe — Master 2 IISE, Université Ibn Zohr
Chaîne complète Big Data pour des compteurs intelligents : ingestion, Data Lake / Lakehouse, traitements Spark, orchestration et dashboard.

## Chaîne
```
simulateur.py → MQTT (Mosquitto) → passerelle.py → Kafka (topic `releves`)
  → Spark / Hudi Bronze → Spark / Hudi Silver → Spark Gold (SQL, DataFrames, MLlib KMeans, anomalies)
  → PostgreSQL → Airflow → Dashboard Streamlit
```

## Technologies
- **Ingestion :** MQTT, Kafka
- **Big Data :** Apache Spark 3.5.1 (DataFrames, Spark SQL, MLlib), Apache Hudi 0.15.0, MinIO (S3)
- **Orchestration :** Apache Airflow
- **Dashboard :** Streamlit, PostgreSQL
- **Déploiement :** Docker Compose

## Structure
```
├── simulateur.py / passerelle.py   # Tâche 1 — Ingestion Kafka (voir README_tache1.md)
├── spark_jobs/                     # Tâche 2 — Bronze / Silver Hudi (voir README_lakehouse.md)
│   ├── ingestion_hudi.py, silver.py, gold.py, export_postgres.py, ...
├── dags/smartgrid_pipeline.py      # Tâche 4 — DAG Airflow (voir README_tache4.md)
├── dashboard/                      # Tâche 4 — Dashboard Streamlit
├── data/                           # informations_households.csv ; block_0.csv à télécharger (voir data/README.md)
├── image/                          # Captures d'écran des résultats
└── docker-compose.yml
```

## Démarrage
```bash
docker compose up -d --build
# 1. Créer le topic Kafka `releves`
# 2. Lancer passerelle.py, puis simulateur.py (6912 relevés)
# 3. Lancer Bronze, Silver puis Gold avec spark-submit (voir README_lakehouse.md et README_tache3.md)
# 4. Airflow : http://localhost:8080 — Dashboard : http://localhost:8501
```

## Données
Smart Meters in London (Kaggle). 48 compteurs, 3 jours (1-3 janvier 2013), 6912 relevés.
Le fichier `data/block_0.csv` (57 Mo) n'est pas poussé sur GitHub — voir `data/README.md` pour le télécharger.

## Résultats
Pipeline complet exécuté avec succès : 6912 messages Kafka, 6912 lignes Silver, 3 jours / 48 profils / 117 anomalies en Gold.

## Sécurité
Les mots de passe dans `docker-compose.yml` (`admin/admin`, `postgres/password`, `minioadmin`) sont des valeurs par défaut pour un TP local uniquement. Ne pas les utiliser en production.

## Équipe
Projet de groupe ISSE-03 :
- **Imad Addioui** — Tâche 3 : Traitements Spark (Spark SQL, DataFrames, MLlib — KMeans, détection d'anomalies)
- Ilhame Benazzouz
- Asmae Nassif
- Youness Ezzaidy
- Nada Bermil

## Auteur
Imad Addioui — Master 2 IISE
