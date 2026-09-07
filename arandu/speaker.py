"""Publish ingested RAPID alerts to the ADSS bulk-alert endpoint.

``worker.py`` calls :class:`Speaker` after its Postgres transaction commits and
before it acknowledges the Redis messages.  The endpoint may therefore receive
an alert more than once if the worker crashes after a successful HTTP request;
``alert_id`` is deliberately stable so the receiving service can de-duplicate
it.
"""

import math

import adss
import requests


class SpeakerError(RuntimeError):
    """The final alert-delivery service did not accept a bulk request."""


def login(base_url, username, password, *, client_factory=adss.ADSSClient):
    """Authenticate with ADSS and return the bearer token for bulk delivery."""
    client = client_factory(base_url=base_url, username=username, password=password)
    token = client.auth.token
    if not token:
        raise SpeakerError("ADSS login did not return a bearer token")
    return token


def flux_njy_to_mag(flux_njy):
    """Convert a positive nJy flux to AB magnitude."""
    if flux_njy is not None and flux_njy > 0:
        return -2.5 * math.log10(flux_njy / 3.631e12)
    return None


def record_to_payload(record, *, source, category):
    """Map a RAPID Avro record to the ADSS bulk-ingest payload contract."""
    dia_source = record.get("diaSource") or {}
    flux = dia_source.get("psfFlux")
    return {
        "alert_id": str(record["diaSourceId"]),
        "source": source,
        "category": category,
        "ra": dia_source.get("ra"),
        "dec": dia_source.get("dec"),
        "mjd": dia_source.get("midpointMjdTai"),
        "magnitude": flux_njy_to_mag(flux),
        "filter_band": dia_source.get("band"),
        "payload": {
            "snr": dia_source.get("snr"),
            "psfFlux": flux,
            "psfFluxErr": dia_source.get("psfFluxErr"),
            "extendedness": dia_source.get("extendedness"),
            "sharpness": dia_source.get("sharpness"),
            "roundness1": dia_source.get("roundness1"),
            "roundness2": dia_source.get("roundness2"),
            "flags": dia_source.get("flags"),
            "sca": dia_source.get("sca"),
            "field": dia_source.get("field"),
            "hp6": dia_source.get("hp6"),
            "hp9": dia_source.get("hp9"),
        },
    }


class Speaker:
    """Synchronous bulk publisher used as the final worker pipeline stage."""

    def __init__(
        self,
        endpoint,
        token=None,
        *,
        base_url=None,
        username=None,
        password=None,
        source="RAPID",
        category="all",
        chunk_size=200,
        timeout=30,
        session=None,
        client_factory=adss.ADSSClient,
    ):
        if not endpoint:
            raise ValueError("speaker endpoint is required")
        if not token:
            if not username or not password:
                raise ValueError("speaker token or ADSS username and password are required")
            token = login(base_url, username, password, client_factory=client_factory)
        if not 1 <= chunk_size <= 1000:
            raise ValueError("speaker chunk_size must be between 1 and 1000")

        self.endpoint = endpoint
        self.source = source
        self.category = category
        self.chunk_size = chunk_size
        self.timeout = timeout
        self.session = session or requests.Session()
        self.session.headers.update(
            {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        )

    def publish_batch(self, alerts):
        """Publish all alerts and return the number accepted by the service."""
        accepted = 0
        for start in range(0, len(alerts), self.chunk_size):
            chunk = alerts[start:start + self.chunk_size]
            response = self.session.post(
                self.endpoint,
                json={
                    "alerts": [
                        record_to_payload(alert, source=self.source, category=self.category)
                        for alert in chunk
                    ]
                },
                timeout=self.timeout,
            )
            if response.status_code != 202:
                raise SpeakerError(
                    f"bulk ingest returned {response.status_code}: {response.text[:300]}"
                )
            try:
                chunk_accepted = response.json().get("count", len(chunk))
            except ValueError:
                chunk_accepted = len(chunk)
            if chunk_accepted != len(chunk):
                raise SpeakerError(
                    f"bulk ingest accepted {chunk_accepted}/{len(chunk)} alerts"
                )
            accepted += chunk_accepted
        return accepted
