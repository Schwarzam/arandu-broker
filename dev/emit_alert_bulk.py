import json
from confluent_kafka import Producer

# Explicit configuration
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
CATEGORY = "rapid-test"
TOPIC = f"alerts.category.{CATEGORY}"

ALERTS = [
    {
        "alert_id": "demo-001",
        "source": "RAPID",
        "category": CATEGORY,
        "payload": {"message": "first alert"},
    },
    {
        "alert_id": "demo-002",
        "source": "RAPID",
        "category": CATEGORY,
        "payload": {"message": "second alert"},
    },
]

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "acks": "all",
    "enable.idempotence": True,
})

for alert in ALERTS:
    producer.produce(
        TOPIC,
        key=alert["alert_id"],
        value=json.dumps(alert).encode("utf-8"),
    )

producer.flush()
print(f"Sent {len(ALERTS)} alerts to {TOPIC}")