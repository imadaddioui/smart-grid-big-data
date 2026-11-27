# Réseau électrique intelligent — Smart Grid (Big Data)

Projet de groupe — **en cours, 2026**
Master 2 IISE, Université Ibn Zohr

Traitement et analyse de données de réseau électrique intelligent avec **Apache Spark**.

## Objectif
Analyser des données massives de consommation électrique pour comprendre les usages, détecter des tendances et préparer des modèles de prédiction.

## Technologies
- **Big Data :** Apache Spark (PySpark, DataFrames, MLlib)
- **Langage :** Python
- **Déploiement :** Docker
- **Outils :** Spark SQL

## Structure
```
smart-grid-big-data/
├── src/
│   └── main.py           # Traitement Spark : lecture, nettoyage, analyse
├── data/
│   └── README.md         # Description des données (ne pas pousser de grosses données)
├── docker-compose.yml    # Environnement Spark avec Docker
├── requirements.txt
└── README.md
```

## Installation
```bash
# Avec Docker
docker compose up -d

# Ou en local
pip install -r requirements.txt
python src/main.py
```

## Ce que fait le code
1. Lecture des données avec Spark DataFrames
2. Nettoyage et préparation
3. Analyse avec Spark SQL
4. Modélisation de base avec MLlib

## Auteur
Imad Addioui — Master 2 IISE
