import json, time
from collections import Counter
from datetime import datetime

try:
    from airflow.sdk import dag, task  # Airflow 3
except ImportError:
    from airflow.decorators import dag, task  # Airflow 2

from confluent_kafka import Consumer


@dag(schedule="*/5 * * * *", start_date=datetime(2026, 1, 1), catchup=False)
def delivery_summary():
    @task
    def summarize():
        c = Consumer({
            "bootstrap.servers": "172.20.0.3:9092",
            "group.id": "airflow-summary-172-20-0-3",
            "auto.offset.reset": "earliest",
        })
        c.subscribe(["delivery-tracking"])
        counts = Counter()
        deadline = time.time() + 15
        while time.time() < deadline:
            msg = c.poll(1.0)
            if msg is None or msg.error():
                continue
            counts[json.loads(msg.value())["status"]] += 1
        c.close()
        print("Delivery summary:", dict(counts))

    summarize()


delivery_summary()
