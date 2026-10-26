import json
import unittest

from arandu.kafka_speaker import KafkaDeliveryError, KafkaSpeaker


class Producer:
    def __init__(self, error=None, remaining=0):
        self.error = error
        self.remaining = remaining
        self.records = []

    def produce(self, topic, *, key, value, on_delivery):
        self.records.append((topic, key, json.loads(value)))
        on_delivery(self.error, None)

    def flush(self, timeout):
        self.timeout = timeout
        return self.remaining


def record(alert_id=42):
    return {
        "alert": {
            "diaSourceId": alert_id,
            "diaSource": {"ra": 1.0, "dec": 2.0, "psfFlux": 10.0, "band": "r"},
        },
        "metadata": [{"enricher_name": "classifier", "value": {"label": "candidate"}}],
        "provenance": {"event_id": str(alert_id), "run_id": "test-run"},
    }


class KafkaSpeakerTests(unittest.TestCase):
    def test_publishes_ai_scope_contract_to_routed_topic(self):
        producer = Producer()
        speaker = KafkaSpeaker(
            "kafka:9092", source="RAPID",
            topic_rules={"classifier": {"candidate": "rapid"}}, producer=producer,
        )

        self.assertEqual(speaker.publish_routed_batch([record()]), 1)

        topic, key, payload = producer.records[0]
        self.assertEqual(topic, "alerts.category.rapid")
        self.assertEqual(key, b"42")
        self.assertEqual(payload["alert_id"], "42")
        self.assertEqual(payload["payload"]["arandu"]["run_id"], "test-run")
        self.assertEqual(payload["payload"]["enrichments"][0]["enricher_name"], "classifier")

    def test_does_not_confirm_batch_when_kafka_reports_an_error(self):
        speaker = KafkaSpeaker("kafka:9092", producer=Producer(error="unavailable"))

        with self.assertRaises(KafkaDeliveryError):
            speaker.publish_routed_batch([record()])


if __name__ == "__main__":
    unittest.main()
