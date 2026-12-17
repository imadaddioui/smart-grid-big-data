# Tâche 3 — Traitements Spark — Smart Grid (Big Data)

Projet de groupe ISSE-03 — Master 2 IISE, Université Ibn Zohr
Ma partie : Tâche 3 — Traitements Spark à partir de la table Hudi Silver.
Dépôt commun du groupe : https://github.com/imadaddioui/smart-grid-big-data-groupe

## Ce que fait cette tâche
À partir de la table Hudi Silver, ce job produit les données analytiques Gold :
1. **Spark SQL** : consommation quotidienne par jour, groupe ACORN et tarif (volume, compteurs, somme, moyenne et pic).
2. **Spark DataFrames** : caractéristiques de consommation par compteur (moyenne, écart-type, pic, profils jour/nuit).
3. **Spark MLlib — KMeans** : regroupement des compteurs en 3 profils, avec standardisation des caractéristiques.
4. **Détection d'anomalies** : relevés supérieurs à la moyenne du compteur + 3 écarts-types (règle statistique simple, pas une détection de fraude certifiée).

## Fichiers
```
├── spark_jobs/
│   ├── gold.py         # Tâche 3 — traitements Spark (SQL, DataFrames, MLlib)
│   └── lake_conf.py    # Configuration Spark / Hudi / MinIO utilisée par gold.py
└── README_tache3.md    # Détails de la tâche (sorties, exécution)
```

## Pré-requis
La table Silver doit déjà exister (Tâche 2) : exécuter d'abord l'ingestion Kafka (Tâche 1) puis Bronze et Silver.
Environnement : Docker, Spark 3.5.1 (Java 17), Hudi 0.15.0, MinIO.

## Exécution
Depuis le dossier du projet complet :
```bash
docker compose exec spark /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0 /opt/jobs/gold.py
```

## Sorties Gold (MinIO, bucket `lake`)
- `s3a://lake/gold/consommation_quotidienne`
- `s3a://lake/gold/profils_compteurs`
- `s3a://lake/gold/anomalies`

Résultats obtenus : 3 jours / 48 profils / 117 anomalies.

## Équipe
Projet de groupe ISSE-03 :
- **Nada Bermil** — Tâche 1 : Ingestion Kafka (simulateur, passerelle MQTT → Kafka)
- **Ilhame Benazzouz** — Tâche 2 : Data Lake / Lakehouse Hudi (Bronze / Silver)
- **Imad Addioui** — Tâche 3 : Traitements Spark (Spark SQL, DataFrames, MLlib)
- **Asmae Nassif** — Tâche 4 : Orchestration Airflow et tableau de bord
- **Youness Ezzaidy** — Appui à la Tâche 3, rapport et présentation

## Auteurs
Nada Bermil, Ilhame Benazzouz, Imad Addioui, Asmae Nassif et Youness Ezzaidy — Master 2 IISE
