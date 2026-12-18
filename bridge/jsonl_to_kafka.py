"""Rejoue un fichier JSONL (produit par simulator.py --out) dans le topic Kafka : donnees historiques / backfill."""
import argparse, json, time
from confluent_kafka import Producer

p = argparse.ArgumentParser()
p.add_argument("fichier")
p.add_argument("--kafka", default="localhost:9092")
p.add_argument("--topic", default="temperature_transport")
p.add_argument("--rate", type=float, default=0, help="messages/seconde (0 = le plus vite possible)")
a = p.parse_args()

prod = Producer({"bootstrap.servers": a.kafka, "linger.ms": 20})
n = 0
with open(a.fichier, encoding="utf-8") as f:
    for ligne in f:
        ligne = ligne.strip()
        if not ligne:
            continue
        d = json.loads(ligne)
        prod.produce(a.topic, key=d["id_vehicule"], value=ligne)
        n += 1
        if n % 5000 == 0:
            prod.flush(); print(f"{n} messages envoyes", flush=True)
        else:
            prod.poll(0)
        if a.rate:
            time.sleep(1 / a.rate)
prod.flush()
print(f"Termine : {n} messages envoyes vers {a.topic}")
