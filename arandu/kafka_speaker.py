"""Direct, acknowledged delivery to AI-Scope's Kafka category topics."""

import json

from arandu.speaker import SpeakerError, record_to_payload


class KafkaDeliveryError(SpeakerError):
    """Kafka did not confirm every record in a delivery batch."""


class KafkaSpeaker:
    """Publish routed alerts to ``alerts.category.<category>`` topics."""

    def __init__(
        self, bootstrap_servers, *, source="RAPID", category="all",
        topic_rules=None, cutout_base_url=None, topic_prefix="alerts.category.",
        client_id="arandu", timeout=30, security_protocol="PLAINTEXT",
        sasl_mechanism="", sasl_username="", sasl_password="", producer=None,
    ):
        self.source = source
        self.category = category
        self.topic_rules = topic_rules or {}
        self.cutout_base_url = cutout_base_url
        self.topic_prefix = topic_prefix
        self.timeout = timeout
        self.last_publish_batches = 0
        if producer is None:
            try:
                from confluent_kafka import Producer
            except ImportError as exc:
                raise RuntimeError("Kafka delivery requires confluent-kafka") from exc
            config = {
                "bootstrap.servers": bootstrap_servers,
                "client.id": client_id,
                "acks": "all",
                "enable.idempotence": True,
                "message.send.max.retries": 5,
            }
            if security_protocol:
                config["security.protocol"] = security_protocol
            if sasl_username or sasl_password:
                if not (sasl_mechanism and sasl_username and sasl_password):
                    raise ValueError("Kafka SASL requires mechanism, username, and password")
                config.update({
                    "sasl.mechanisms": sasl_mechanism,
                    "sasl.username": sasl_username,
                    "sasl.password": sasl_password,
                })
            producer = Producer(config)
        self.producer = producer

    @staticmethod
    def _as_categories(value):
        if isinstance(value, str):
            return [value] if value else []
        return [str(category) for category in value if str(category)] if value else []

    def categories_for(self, enrichments):
        matched = []
        for enrichment in enrichments or ():
            rules = self.topic_rules.get(enrichment.get("enricher_name"))
            if rules is None:
                continue
            if isinstance(rules, (str, list, tuple)):
                matched.extend(self._as_categories(rules))
                continue
            if not isinstance(rules, dict):
                raise SpeakerError("each SPEAKER_TOPIC_RULES entry must be a string, list, or object")
            value = enrichment.get("value") or {}
            label = value.get("label", value.get("class")) if isinstance(value, dict) else None
            matched.extend(self._as_categories(rules.get(label, rules.get("*"))))
        return list(dict.fromkeys(matched)) or [self.category]

    def publish_routed_batch(self, records):
        errors = []

        def delivered(error, _message):
            if error is not None:
                errors.append(str(error))

        categories = set()
        for record in records:
            for category in self.categories_for(record.get("metadata")):
                alert = record["alert"]
                payload = record_to_payload(
                    alert, source=self.source, category=category,
                    cutout_base_url=self.cutout_base_url,
                    provenance=record.get("provenance"),
                    enrichments=record.get("metadata"),
                )
                self.producer.produce(
                    self.topic_prefix + category,
                    key=payload["alert_id"].encode("utf-8"),
                    value=json.dumps(payload, allow_nan=False).encode("utf-8"),
                    on_delivery=delivered,
                )
                categories.add(category)
        remaining = self.producer.flush(self.timeout)
        if remaining or errors:
            raise KafkaDeliveryError(
                f"Kafka delivery incomplete: remaining={remaining}, errors={errors[:3]}"
            )
        self.last_publish_batches = len(categories)
        return len(records)
