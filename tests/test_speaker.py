import unittest
from types import SimpleNamespace
from unittest.mock import patch

from arandu.speaker import Speaker, SpeakerError, record_to_payload
from arandu.worker import drain


class Response:
    def __init__(self, status_code, body=None, text=""):
        self.status_code = status_code
        self.body = body
        self.text = text

    def json(self):
        if isinstance(self.body, Exception):
            raise self.body
        return self.body


class Session:
    def __init__(self, responses):
        self.headers = {}
        self.responses = iter(responses)
        self.requests = []

    def post(self, endpoint, *, json, timeout):
        self.requests.append((endpoint, json, timeout))
        return next(self.responses)


class Redis:
    def __init__(self):
        self.metrics = {}

    def hincrby(self, key, field, amount=1):
        self.metrics[(key, field)] = self.metrics.get((key, field), 0) + amount


def alert(alert_id):
    return {
        "diaSourceId": alert_id,
        "diaSource": {"ra": 12.3, "dec": -45.6, "psfFlux": 3631000000000.0, "band": "r"},
    }


class SpeakerTests(unittest.TestCase):
    def test_speaker_logs_in_when_no_token_is_configured(self):
        class Client:
            def __init__(self, **kwargs):
                self.kwargs = kwargs
                self.auth = SimpleNamespace(token="logged-in-token")

        session = Session([])
        Speaker(
            "https://example.test/bulk",
            base_url="https://example.test",
            username="user",
            password="password",
            session=session,
            client_factory=Client,
        )

        self.assertEqual(session.headers["Authorization"], "Bearer logged-in-token")

    def test_speaker_refreshes_its_login_before_token_expiry(self):
        now = [0]
        tokens = iter(["first-token", "refreshed-token"])

        class Client:
            def __init__(self, **kwargs):
                self.auth = SimpleNamespace(token=next(tokens))

        session = Session([Response(202, {"count": 1}), Response(202, {"count": 1})])
        speaker = Speaker(
            "https://example.test/bulk",
            base_url="https://example.test",
            username="user",
            password="password",
            login_refresh_seconds=10,
            session=session,
            client_factory=Client,
            clock=lambda: now[0],
        )

        speaker.publish_batch([alert(1)])
        now[0] = 10
        speaker.publish_batch([alert(2)])

        self.assertEqual(session.headers["Authorization"], "Bearer refreshed-token")

    def test_speaker_relogs_in_and_retries_an_unexpected_401_once(self):
        tokens = iter(["first-token", "replacement-token"])

        class Client:
            def __init__(self, **kwargs):
                self.auth = SimpleNamespace(token=next(tokens))

        session = Session([Response(401, text="expired"), Response(202, {"count": 1})])
        speaker = Speaker(
            "https://example.test/bulk", base_url="https://example.test",
            username="user", password="password", session=session, client_factory=Client,
        )

        self.assertEqual(speaker.publish_batch([alert(1)]), 1)
        self.assertEqual(len(session.requests), 2)
        self.assertEqual(session.headers["Authorization"], "Bearer replacement-token")

    def test_payload_uses_stable_alert_id_and_ab_magnitude(self):
        payload = record_to_payload(alert(42), source="RAPID", category="all")

        self.assertEqual(payload["alert_id"], "42")
        self.assertEqual(payload["source"], "RAPID")
        self.assertEqual(payload["category"], "all")
        self.assertEqual(payload["magnitude"], 0.0)

    def test_payload_includes_urls_for_available_cutouts(self):
        alert_with_cutout = alert(42) | {"cutoutScience": b"fits"}
        payload = record_to_payload(
            alert_with_cutout,
            source="RAPID",
            category="all",
            cutout_base_url="https://broker.example/cutouts/",
        )

        self.assertEqual(
            payload["payload"]["cutouts"],
            {"science": "https://broker.example/cutouts/42/science.fits"},
        )

    def test_routed_delivery_preserves_arandu_provenance(self):
        session = Session([Response(202, {"count": 1})])
        speaker = Speaker("https://example.test/bulk", "token", session=session)

        speaker.publish_routed_batch([{
            "alert": alert(42),
            "metadata": [],
            "provenance": {"event_id": "42", "run_id": "benchmark-01"},
        }])

        delivered = session.requests[0][1]["alerts"][0]
        self.assertEqual(
            delivered["payload"]["arandu"],
            {"event_id": "42", "run_id": "benchmark-01"},
        )

    def test_routed_delivery_includes_enrichment_update(self):
        session = Session([Response(202, {"count": 1})])
        speaker = Speaker("https://example.test/bulk", "token", session=session)
        metadata = [{"enricher_name": "slow-model", "value": {"label": "candidate"}}]

        speaker.publish_routed_batch([{"alert": alert(42), "metadata": metadata}])

        self.assertEqual(session.requests[0][1]["alerts"][0]["payload"]["enrichments"], metadata)

    def test_publish_chunks_at_the_service_limit(self):
        session = Session([Response(202, {"count": 2}), Response(202, {"count": 1})])
        speaker = Speaker("https://example.test/bulk", "token", chunk_size=2, session=session)

        accepted = speaker.publish_batch([alert(1), alert(2), alert(3)])

        self.assertEqual(accepted, 3)
        self.assertEqual([len(request[1]["alerts"]) for request in session.requests], [2, 1])
        self.assertEqual(session.headers["Authorization"], "Bearer token")

    def test_partial_acceptance_is_not_acknowledged(self):
        session = Session([Response(202, {"count": 1})])
        speaker = Speaker("https://example.test/bulk", "token", session=session)

        with self.assertRaises(SpeakerError):
            speaker.publish_batch([alert(1), alert(2)])

    def test_routes_classifier_labels_to_admin_configured_categories(self):
        session = Session([Response(202, {"count": 1}), Response(202, {"count": 1})])
        speaker = Speaker(
            "https://example.test/bulk",
            "token",
            category="all",
            topic_rules={
                "simple-transient-classifier": {
                    "high_confidence_transient": "rapid-high-confidence",
                    "*": "rapid-candidates",
                },
                "detection-quality": {"usable": "rapid-quality"},
            },
            session=session,
        )

        accepted = speaker.publish_routed_batch([
            {
                "alert": alert(1),
                "metadata": [
                    {"enricher_name": "simple-transient-classifier", "value": {"label": "high_confidence_transient"}},
                    {"enricher_name": "detection-quality", "value": {"label": "usable"}},
                ],
            }
        ])

        self.assertEqual(accepted, 1)
        self.assertEqual(
            [request[1]["alerts"][0]["category"] for request in session.requests],
            ["rapid-high-confidence", "rapid-quality"],
        )

    def test_worker_acks_only_after_speaker_accepts_committed_alerts(self):
        redis_client = Redis()
        args = SimpleNamespace(save_cutouts=False, cutout_dir="", cutout_base_url="")
        decoded = {"alert": alert(1), "metadata": []}

        class FailingSpeaker:
            chunk_size = 200

            def publish_batch(self, alerts):
                self.alerts = alerts
                raise SpeakerError("unavailable")

        speaker = FailingSpeaker()
        with (
            patch("arandu.worker.decode_message", return_value=decoded),
            patch("arandu.worker.ingest_batch") as ingest_batch,
        ):
            ack_ids = drain(redis_client, {}, args, [(b"1-0", {})], speaker)

        ingest_batch.assert_called_once()
        self.assertEqual(speaker.alerts, [alert(1)])
        self.assertEqual(ack_ids, [])


if __name__ == "__main__":
    unittest.main()
