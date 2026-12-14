# Real-Time Delivery Tracking Pipeline (Kafka + Airflow + Python)

End-to-end data engineering project simulating live GPS & delivery status streaming for 3 agents in Chennai using Apache Kafka (KRaft), Apache Airflow (Astro CLI), Docker, and uv.

## Architecture
1. Producer (producer.py): Streams simulated Chennai GPS coordinates and delivery statuses (picked_up, on_the_way, delivered) every second to the delivery-tracking Kafka topic.
2. Broker (apache/kafka:3.9.0): Runs in Docker via airflow/docker-compose.override.yml.
3. Live Consumer (consumer.py): Reads and prints real-time agent telemetry from localhost:9092.
4. Airflow Batch DAG (airflow/dags/delivery_summary.py): Aggregates status counts every 5 minutes from kafka:29092.

## Quick Start
- Terminal 1 (Airflow + Kafka): cd airflow -> astro dev start
- Terminal 2 (Producer): uv run producer.py
- Terminal 3 (Live Consumer): uv run consumer.py
