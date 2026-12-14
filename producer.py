import json
import random
import time
from datetime import datetime, timezone
from confluent_kafka import Producer

conf = {"bootstrap.servers": "localhost:9092"}
producer = Producer(conf)

# Erode city base coordinates (Perundurai Road, Brough Road, Bhavani)
AGENTS = {
    "agent_1": {"lat": 11.3410, "lon": 77.7172, "area": "Erode_Central"},
    "agent_2": {"lat": 11.3285, "lon": 77.6948, "area": "Perundurai_Road"},
    "agent_3": {"lat": 11.4457, "lon": 77.6822, "area": "Bhavani"},
}

STATUSES = ["picked_up", "on_the_way", "delivered"]

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")

print("Starting Erode live delivery tracking producer... Press Ctrl+C to stop.")

try:
    while True:
        agent_id = random.choice(list(AGENTS.keys()))
        AGENTS[agent_id]["lat"] += round(random.uniform(-0.0015, 0.0015), 6)
        AGENTS[agent_id]["lon"] += round(random.uniform(-0.0015, 0.0015), 6)

        event = {
            "agent_id": agent_id,
            "city": "Erode",
            "area": AGENTS[agent_id]["area"],
            "latitude": round(AGENTS[agent_id]["lat"], 6),
            "longitude": round(AGENTS[agent_id]["lon"], 6),
            "status": random.choice(STATUSES),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

        producer.produce(
            "delivery-tracking",
            key=agent_id,
            value=json.dumps(event),
            callback=delivery_report,
        )
        producer.poll(0)
        print(f"Sent: {event}")
        time.sleep(1)
except KeyboardInterrupt:
    print("\nStopping producer...")
finally:
    producer.flush()
