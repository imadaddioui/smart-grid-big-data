\# Ingestion Kafka : Smart Grid (ISSE-03)



\## Chaîne

simulateur.py → MQTT (Mosquitto) → passerelle.py → Kafka (topic `releves`)



\## Démarrage

1\. Docker Desktop lancé, puis `docker compose up -d`

2\. Créer le topic (une seule fois) :

&#x20;  docker exec -it projet-kafka-1 /opt/kafka/bin/kafka-topics.sh --create --topic releves --bootstrap-server localhost:9092

3\. Fenêtre 1 : `python passerelle.py` (TOUJOURS avant le simulateur)

4\. Fenêtre 2 : `python simulateur.py`



Prérequis : `python -m pip install paho-mqtt kafka-python-ng`



\## Données

Smart Meters in London (Kaggle), `data/block\_0.csv`.

48 compteurs, 3 jours (1 à 3 janvier 2013), 1 relevé / 30 min = 6912 relevés.



\## Format des messages

{"meter\_id": "MAC000002", "ts": "2013-01-01 00:00:00", "kwh": 0.219}



\- meter\_id : identifiant du compteur (texte)

\- ts : horodatage "YYYY-MM-DD HH:MM:SS" (texte)

\- kwh : consommation sur 30 minutes (nombre)



\## Adresses Kafka

\- Depuis Windows : localhost:9092

\- Depuis un conteneur Docker (Spark, Airflow) : kafka:29092

