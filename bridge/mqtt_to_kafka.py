"""Pont MQTT -> Kafka (alternative simple a Kafka Connect). Cle Kafka = id_vehicule."""
import json, argparse
import paho.mqtt.client as mqtt
from confluent_kafka import Producer

p = argparse.ArgumentParser()
p.add_argument("--mqtt", default="localhost")
p.add_argument("--kafka", default="localhost:9092")
p.add_argument("--topic", default="temperature_transport")
a = p.parse_args()

prod = Producer({"bootstrap.servers": a.kafka, "broker.address.family": "v4"})

def on_message(client, userdata, m):
    try:
        d = json.loads(m.payload)
        prod.produce(a.topic, key=d["id_vehicule"], value=m.payload)
        prod.poll(0)
    except Exception as e:
        print("message ignore:", e)

c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
c.on_connect = lambda cl, u, f, rc, props=None: cl.subscribe("coldchain/+/mesures", qos=1)
c.on_message = on_message
c.connect(a.mqtt, int(__import__("os").getenv("MQTT_PORT", "1883")))
c.loop_forever()
