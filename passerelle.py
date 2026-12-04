import json
import paho.mqtt.client as mqtt
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def on_message(client, userdata, msg):
    data = json.loads(msg.payload)
    producer.send("releves", data)
    producer.flush()
    print("Transmis à Kafka :", data)

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.on_message = on_message
client.connect("localhost", 1883)
client.subscribe("grid/releves")
print("Passerelle démarrée...")
client.loop_forever()