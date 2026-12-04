# Tâche 3 — Traitements Spark (ISSE-03 Smart Grid)

## Objectif
À partir de la table Hudi Silver, créer les données analytiques Gold pour le projet Smart Grid.

## Traitements implémentés
1. **Spark SQL** : consommation quotidienne par jour, groupe ACORN et tarif (volume, compteurs, somme, moyenne et pic).
2. **Spark DataFrames** : caractéristiques de consommation par compteur (moyenne, écart-type, pic, profils jour/nuit).
3. **Spark MLlib — KMeans** : regroupement des compteurs en 3 profils, avec standardisation des caractéristiques.
4. **Détection d'anomalies** : relevés supérieurs à la moyenne du compteur + 3 écarts-types (règle statistique simple).
5. **Hudi Gold** : écriture des trois résultats dans MinIO, bucket `lake`.

## Pré-requis
Les étapes de Tâche 1 (publication Kafka) et Tâche 2 (Bronze puis Silver) doivent être exécutées avant Tâche 3. Docker Compose doit être démarré.

## Exécution
Depuis le dossier `projet` :

```powershell
docker compose exec spark /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0 /opt/jobs/gold.py
```

## Sorties Gold
- `s3a://lake/gold/consommation_quotidienne`
- `s3a://lake/gold/profils_compteurs`
- `s3a://lake/gold/anomalies`

MinIO Console : http://localhost:9001 (identifiants de ce docker-compose : `minioadmin` / `minioadmin`).

## Pour Tâche 4
Le DAG Airflow et le dashboard peuvent lire ces tables avec Spark/Hudi. Les noms des colonnes sont décrits dans `gold.py`.

## Note
Le script est intégré au projet mais n'a pas été exécuté dans votre environnement Docker. Il faut le lancer et vérifier les trois tables Gold avant de déclarer la tâche validée. La règle 3-sigma est une détection simple de pics et doit être présentée comme telle, pas comme une détection de fraude certifiée.
