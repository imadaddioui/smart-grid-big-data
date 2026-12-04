# Data Lake et Lakehouse Hudi : Smart Grid (Ilhame)

## Chaîne
Kafka (topic `releves`) → Spark (`ingestion_hudi.py`) → Hudi Bronze → Spark (`silver.py`) → Hudi Silver

## Démarrage
1. Docker Desktop lancé, puis `docker compose up -d`
2. Kafka doit contenir les 6912 relevés (voir le README de l'étudiante 1)
3. Ingestion Bronze :
   docker compose exec spark /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /opt/jobs/ingestion_hudi.py
4. Couche Silver :
   docker compose exec spark /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0 /opt/jobs/silver.py

Versions : Spark 3.5.1 (Java 17), Hudi 0.15.0. Prévoir au moins 5 Go libres sur C: pour Docker.

## Tables
- Bronze : `/data/lake/releves_bronze` (Windows : `projet\lake\releves_bronze`)
- Silver : `/data/lake/releves_silver` (Windows : `projet\lake\releves_silver`)

Lecture : `spark.read.format("hudi").load("/data/lake/releves_silver")`
Le dossier `lake` est monté dans Spark par le docker-compose (`./lake:/data/lake`).

## Schéma Bronze
- meter_id : identifiant du compteur (texte)
- ts : horodatage (timestamp)
- kwh : consommation sur 30 minutes (nombre)
- jour : date du relevé (partition)

## Schéma Silver
Même colonnes que Bronze, plus :
- tarif : `Std` (standard) ou `ToU` (tarif horaire)
- acorn : catégorie ACORN du foyer (`Inconnu` si absente)
- acorn_groupe : Affluent, Comfortable, Adversity ou `Inconnu`

Nettoyage appliqué : valeurs nulles, kWh négatifs et doublons supprimés.
Clé : `meter_id` + `ts`. Partition : `jour`.

## Volume
6912 relevés, 48 compteurs, 3 jours (1 à 3 janvier 2013), dans Bronze et Silver.

## Fonctionnalités Hudi
- Upsert : relancer l'ingestion ne crée pas de doublons (table à 6912 lignes)
- Time travel : lecture de la table à un commit donné
- Requête incrémentale : lecture des données modifiées après un commit
- Démo : `spark_jobs/demo_hudi.py`

## COW vs MOR
Choix : COW (Copy On Write). Les données sont peu nombreuses, chargées par lot, et lues souvent (Spark, dashboard). COW donne des lectures rapides et aucune compaction à gérer. MOR serait préférable pour des écritures continues et fréquentes.

## Pour l'étudiante 3
Partir de la table Silver pour créer les agrégats Gold (par exemple consommation par jour et par groupe ACORN).

## Tâche 3 — Traitements Spark
Après la création de Silver, exécuter `spark_jobs/gold.py` (voir `README_tache3.md`). Le job produit les agrégats quotidiens, profils KMeans et relevés anormaux dans les tables Gold de MinIO.
