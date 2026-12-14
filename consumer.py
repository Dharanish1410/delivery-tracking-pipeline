import json
from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "live-view",
    "auto.offset.reset": "latest",
})
c.subscribe(["delivery-tracking"])

print("Live tracking started. Ctrl+C to stop.")
while True:
    msg = c.poll(1.0)
    if msg is None or msg.error():
        continue
    e = json.loads(msg.value())
    print(f"{e['agent']} -> ({e['lat']}, {e['lon']}) [{e['status']}]")
