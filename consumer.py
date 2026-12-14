import json
from confluent_kafka import Consumer

conf = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "live-tracker-erode",
    "auto.offset.reset": "latest",
}

consumer = Consumer(conf)
consumer.subscribe(["delivery-tracking"])

print("Live Erode tracking started. Ctrl+C to stop.")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        e = json.loads(msg.value().decode("utf-8"))
        agent = e.get("agent_id") or e.get("agent")
        lat = e.get("latitude") or e.get("lat")
        lon = e.get("longitude") or e.get("lon")
        city = e.get("city", "Erode")
        area = e.get("area", "")
        print(f"{agent} ({city} - {area}) -> ({lat}, {lon}) [{e['status']}]")
except KeyboardInterrupt:
    print("\nStopping consumer...")
finally:
    consumer.close()
