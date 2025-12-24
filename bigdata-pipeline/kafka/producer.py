import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

TOPIC = "ecom_events"
BOOTSTRAP = "127.0.0.1:9092"
 

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

event_types = ["view", "add_to_cart", "purchase"]
devices = ["mobile", "desktop", "tablet"]
products = [f"P{str(i).zfill(4)}" for i in range(1, 51)]

def make_event():
    etype = random.choices(event_types, weights=[70, 20, 10])[0]
    price = round(random.uniform(5, 300), 2)
    return {
        "eventTime": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "eventType": etype,
        "userId": f"U{random.randint(1, 200)}",
        "sessionId": f"S{random.randint(1, 1000)}",
        "productId": random.choice(products),
        "price": price,
        "device": random.choice(devices),
    }

if __name__ == "__main__":
    print(f"Producing to {TOPIC} on {BOOTSTRAP} ...")
    n = 20  # <- nombre d'événements à envoyer

    for i in range(n):
        ev = make_event()
        producer.send(TOPIC, ev)
        producer.flush()
        print(ev)
        time.sleep(1)

    producer.close()
    print("DONE")
