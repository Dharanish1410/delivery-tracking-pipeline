import json, time, random
from confluent_kafka import Producer

p = Producer({"bootstrap.servers": "localhost:9092"})
agents = {
    f"agent-{i}": [13.0827 + random.uniform(-0.01, 0.01), 80.2707 + random.uniform(-0.01, 0.01)]
    for i in range(1, 4)
}
statuses = ["picked_up", "on_the_way", "delivered"]

print("Producer started. Ctrl+C to stop.")
while True:
    for agent, pos in agents.items():
        pos[0] += random.uniform(-0.0005, 0.0005)
        pos[1] += random.uniform(-0.0005, 0.0005)
        event = {
            "agent": agent,
            "lat": round(pos[0], 5),
            "lon": round(pos[1], 5),
            "status": random.choice(statuses),
            "ts": time.time(),
        }
        p.produce("delivery-tracking", key=agent, value=json.dumps(event))
    p.flush()
    time.sleep(1)
