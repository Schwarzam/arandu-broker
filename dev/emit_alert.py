import json
import os
import requests
from confluent_kafka import Producer

CATEGORY = "rapid-test"
BASE_URL = os.getenv("SPEAKER_BASE_URL", "https://ai-scope.cbpf.br")
TOKEN = os.environ["AI_SCOPE_TOKEN"]
BOOTSTRAP = "kafka:9092"

headers = {"Authorization": f"Bearer {TOKEN}"}

# Create the AI-Scope category first; 409 means it already exists.
r = requests.post(
    f"{BASE_URL}/adss/v1/alerts/categories",
    headers={**headers, "Content-Type": "application/json"},
    json={"name": CATEGORY, "description": "Test category"},
)
if r.status_code not in (201, 409):
    r.raise_for_status()

alert = {
    "alert_id": "demo-001",
    "source": "RAPID",
    "category": CATEGORY,
    "ra": 10.1,
    "dec": -20.2,
    "mjd": 60000.0,
    "magnitude": 19.5,
    "filter_band": "r",
    "payload": {"message": "hello from Kafka"},
}

producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "acks": "all",
    "enable.idempotence": True,
})

producer.produce(
    f"alerts.category.{CATEGORY}",
    key=alert["alert_id"],
    value=json.dumps(alert).encode(),
)

if producer.flush(30) != 0:
    raise RuntimeError("Kafka delivery failed")

print(f"sent to alerts.category.{CATEGORY}")