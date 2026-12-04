import json
import time
import csv
import paho.mqtt.client as mqtt

JOURS = ("2013-01-01", "2013-01-02", "2013-01-03")  # à adapter

rows = []
with open("data/block_0.csv", encoding="utf-8") as f:
    for row in csv.DictReader(f):
        ts = row["tstp"][:19]
        valeur = row["energy(kWh/hh)"].strip()
        if ts[:10] in JOURS and valeur not in ("", "Null"):
            rows.append((ts, row["LCLid"], float(valeur)))

rows.sort()  # ordre chronologique, compteurs mélangés
print(len(rows), "relevés à envoyer,", len({r[1] for r in rows}), "compteurs")

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.connect("localhost", 1883)
client.loop_start()

for i, (ts, meter, kwh) in enumerate(rows, 1):
    msg = {"meter_id": meter, "ts": ts, "kwh": kwh}
    client.publish("grid/releves", json.dumps(msg), qos=1)
    if i % 500 == 0:
        print(i, "envoyés")
    time.sleep(0.01)

time.sleep(2)
client.loop_stop()
client.disconnect()
print("Terminé :", len(rows), "relevés")