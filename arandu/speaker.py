"""Publish ingested RAPID alerts to the ADSS bulk-alert endpoint.

``worker.py`` calls :class:`Speaker` after its Postgres transaction commits and
before it acknowledges the Redis messages.  The endpoint may therefore receive
an alert more than once if the worker crashes after a successful HTTP request;
``alert_id`` is deliberately stable so the receiving service can de-duplicate
it.
"""

import math
import time
from datetime import datetime

import adss
import requests


class SpeakerError(RuntimeError):
    """The final alert-delivery service did not accept a bulk request."""


class SpeakerHTTPError(SpeakerError):
    """A final-delivery HTTP request failed with a status code."""

    def __init__(self, status_code, message):
        super().__init__(message)
        self.status_code = status_code


CUTOUTS = (
    ("cutoutScience", "science"),
    ("cutoutReference", "reference"),
    ("cutoutTemplate", "reference"),
    ("cutoutDifference", "difference"),
)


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


def delivery_enrichments(enrichments):
    """Make database timestamps safe for the AI-Scope JSON contract."""
    normalized = []
    for result in enrichments or ():
        value = dict(result)
        if isinstance(value.get("enriched_at"), datetime):
            value["enriched_at"] = value["enriched_at"].isoformat()
        normalized.append(value)
    return normalized


def record_to_payload(
    record, *, source, category, cutout_base_url=None, provenance=None, enrichments=None,
):
    """Map a RAPID Avro record to the ADSS bulk-ingest payload contract."""
    dia_source = record.get("diaSource") or {}
    flux = dia_source.get("psfFlux")
    payload = {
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
    }
    if cutout_base_url:
        cutouts = {
            kind: f"{cutout_base_url.rstrip('/')}/{record['diaSourceId']}/{kind}.fits"
            for field, kind in CUTOUTS
            if record.get(field) is not None
        }
        if cutouts:
            payload["cutouts"] = cutouts
    if provenance:
        # AI-Scope stores and forwards this open JSON payload unchanged. Keep
        # broker provenance namespaced so it cannot collide with survey fields.
        payload["arandu"] = provenance
    if enrichments:
        payload["enrichments"] = delivery_enrichments(enrichments)

    return {
        "alert_id": str(record["diaSourceId"]),
        "source": source,
        "category": category,
        "ra": dia_source.get("ra"),
        "dec": dia_source.get("dec"),
        "mjd": dia_source.get("midpointMjd", dia_source.get("midpointMjdTai")),
        "magnitude": flux_njy_to_mag(flux),
        "filter_band": dia_source.get("band"),
        "payload": payload,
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
        topic_rules=None,
        cutout_base_url=None,
        chunk_size=200,
        timeout=30,
        login_refresh_seconds=7 * 60 * 60 + 45 * 60,
        session=None,
        client_factory=adss.ADSSClient,
        clock=None,
    ):
        if not endpoint:
            raise ValueError("speaker endpoint is required")
        if not token:
            if not username or not password:
                raise ValueError("speaker token or ADSS username and password are required")
            token = login(base_url, username, password, client_factory=client_factory)
        if not 1 <= chunk_size <= 1000:
            raise ValueError("speaker chunk_size must be between 1 and 1000")
        if login_refresh_seconds <= 0:
            raise ValueError("speaker login_refresh_seconds must be positive")

        self.endpoint = endpoint
        self.base_url = base_url
        self.username = username
        self.password = password
        self.source = source
        self.category = category
        self.topic_rules = topic_rules or {}
        self.cutout_base_url = cutout_base_url
        self.chunk_size = chunk_size
        self.timeout = timeout
        self.login_refresh_seconds = login_refresh_seconds
        self.client_factory = client_factory
        self.clock = clock or time.monotonic
        self.last_publish_batches = 0
        self.next_login = (
            self.clock() + login_refresh_seconds if username and password else None
        )
        self.session = session or requests.Session()
        self._set_token(token)

    def _set_token(self, token):
        self.session.headers.update(
            {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        )

    def refresh_login_if_due(self):
        """Re-authenticate before the ADSS bearer token reaches its lifetime."""
        if self.next_login is None or self.clock() < self.next_login:
            return False
        token = login(
            self.base_url,
            self.username,
            self.password,
            client_factory=self.client_factory,
        )
        self._set_token(token)
        self.next_login = self.clock() + self.login_refresh_seconds
        return True

    def refresh_login(self):
        """Immediately replace an expired/revoked bearer token."""
        if not self.username or not self.password:
            return False
        token = login(
            self.base_url,
            self.username,
            self.password,
            client_factory=self.client_factory,
        )
        self._set_token(token)
        self.next_login = self.clock() + self.login_refresh_seconds
        return True

    def publish_batch(self, alerts):
        """Publish all alerts to the configured default category."""
        return self._publish_by_category({self.category: alerts})

    @staticmethod
    def _as_categories(value):
        if isinstance(value, str):
            return [value] if value else []
        return [str(category) for category in value if str(category)] if value else []

    def categories_for(self, enrichments):
        """Resolve model classifications through the admin-owned topic policy.

        Community enrichers only emit model results. They do not choose external
        ADSS categories; the broker operator maps model names and labels to
        categories, preventing an untrusted plugin from publishing elsewhere.
        """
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
        # Stable de-duplication protects a listener from receiving the same
        # alert twice when more than one classifier maps to one category.
        return list(dict.fromkeys(matched)) or [self.category]

    def publish_routed_batch(self, records):
        """Publish records to categories selected from their enrichment results.

        ``records`` contains ``{"alert": ..., "metadata": [...]}`` objects.
        A record may be delivered to several categories; all deliveries must be
        accepted or the Redis source entries remain pending for retry.
        """
        grouped = {}
        for record in records:
            for category in self.categories_for(record.get("metadata")):
                grouped.setdefault(category, []).append(record)
        self._publish_by_category(grouped)
        return len(records)

    def _publish_by_category(self, grouped_alerts):
        """POST groups of alerts, chunked separately for each ADSS category."""
        self.refresh_login_if_due()
        accepted = 0
        self.last_publish_batches = 0
        for category, alerts in grouped_alerts.items():
            for start in range(0, len(alerts), self.chunk_size):
                chunk = alerts[start:start + self.chunk_size]
                body = {"alerts": [
                    record_to_payload(
                        item.get("alert", item), source=self.source, category=category,
                        cutout_base_url=self.cutout_base_url,
                        provenance=item.get("provenance") if isinstance(item, dict) and "alert" in item else None,
                        enrichments=item.get("metadata") if isinstance(item, dict) and "alert" in item else None,
                    )
                    for item in chunk
                ]}
                response = self.session.post(self.endpoint, json=body, timeout=self.timeout)
                # A token can be revoked or expire before the scheduled refresh.
                # Re-login once and replay only the rejected chunk.  Retrying a
                # 401 with the same token would only amplify an outage.
                if response.status_code == 401 and self.refresh_login():
                    response = self.session.post(self.endpoint, json=body, timeout=self.timeout)
                if response.status_code != 202:
                    raise SpeakerHTTPError(
                        response.status_code,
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
                self.last_publish_batches += 1
        return accepted
