"""Helpers and result contract for enrichment plugins."""

import re
from dataclasses import dataclass, field
from typing import Any

from peewee import fn

from arandu import db
from arandu import models as m

VALID_HISTORY_MODES = {"payload", "db", "both"}
SPECIAL_DB_TO_AVRO = {
    "dia_object": "diaObjectId",
    "dia_source": "diaSourceId",
    "ascending_node": "Omega",
    "argument_of_periapsis": "omega",
    "mean_anomaly": "M",
    "absolute_magnitude": "H",
    "slope_parameter": "G",
}


@dataclass
class EnrichmentResult:
    """A model prediction and the Avro alert that continues downstream.

    ``value`` and ``additionals`` are stored as JSONB, allowing enrichers to
    evolve their output without a relational schema migration.
    """

    alert: dict[str, Any]
    value: Any
    additionals: dict[str, Any] = field(default_factory=dict)


def snake_to_camel(name):
    mapped = SPECIAL_DB_TO_AVRO.get(name)
    if mapped is not None:
        return mapped
    return re.sub(r"_([a-z0-9])", lambda m: m.group(1).upper(), name)


def to_avro_row(row):
    return {snake_to_camel(key): value for key, value in row.items()}


class EnrichmentContext:
    """Controlled access to shared resources for enrichment plugins."""

    def __init__(self, history_limit=50, allow_db_history=True, history_mode="db"):
        if history_mode not in VALID_HISTORY_MODES:
            raise ValueError(
                f"history_mode must be one of {sorted(VALID_HISTORY_MODES)}, got {history_mode!r}"
            )
        self.history_limit = history_limit
        self.allow_db_history = allow_db_history
        self.history_mode = history_mode

    def _ensure_db(self):
        if db.database.is_closed():
            db.database.connect(reuse_if_open=True)

    def get_payload_history(self, alert):
        """Return historical dia_source rows embedded in the alert payload."""
        return list(alert.get("prvDiaSources") or [])

    def get_alert_row(self, dia_source_id):
        """Return the alert row for a diaSourceId, or None if missing."""
        if not self.allow_db_history:
            raise RuntimeError("DB history access is disabled")
        self._ensure_db()
        row = (
            m.Alert.select()
            .where(m.Alert.dia_source == dia_source_id)
            .dicts()
            .first()
        )
        if row is None:
            return None
        return to_avro_row(row)

    def get_dia_source(self, dia_source_id):
        """Return one dia_source row by ID, or None if missing."""
        if not self.allow_db_history:
            raise RuntimeError("DB history access is disabled")
        self._ensure_db()
        row = (
            m.DiaSource.select()
            .where(m.DiaSource.dia_source_id == dia_source_id)
            .dicts()
            .first()
        )
        if row is None:
            return None
        return to_avro_row(row)

    def get_object_history(
        self,
        dia_object_id,
        *,
        limit=None,
        before_mjd=None,
        newest_first=True,
    ):
        """Return dia_source history rows for one diaObjectId.

        By default, returns at most ``history_limit`` rows. ``before_mjd`` lets a
        plugin exclude detections newer than the current alert time.
        """
        if not self.allow_db_history:
            raise RuntimeError("DB history access is disabled")
        if dia_object_id is None:
            return []

        self._ensure_db()
        row_limit = self.history_limit if limit is None else limit
        query = m.DiaSource.select().where(m.DiaSource.dia_object == dia_object_id)
        if before_mjd is not None:
            query = query.where(m.DiaSource.midpoint_mjd < before_mjd)
        order = (
            m.DiaSource.midpoint_mjd.desc()
            if newest_first
            else m.DiaSource.midpoint_mjd.asc()
        )
        query = query.order_by(order)
        if row_limit and row_limit > 0:
            query = query.limit(row_limit)
        return [to_avro_row(row) for row in query.dicts()]

    def count_object_history(self, dia_object_id, *, before_mjd=None):
        """Return the number of dia_source rows for one diaObjectId."""
        if not self.allow_db_history:
            raise RuntimeError("DB history access is disabled")
        if dia_object_id is None:
            return 0

        self._ensure_db()
        query = m.DiaSource.select(fn.COUNT(m.DiaSource.dia_source_id)).where(
            m.DiaSource.dia_object == dia_object_id
        )
        if before_mjd is not None:
            query = query.where(m.DiaSource.midpoint_mjd < before_mjd)
        return query.scalar() or 0

    def get_selected_history(self, alert, *, limit=None, newest_first=True):
        """Return history rows using the configured source selection."""
        dia_source = alert["diaSource"]
        payload_history = self.get_payload_history(alert)

        if self.history_mode == "payload":
            rows = payload_history
        elif self.history_mode == "db":
            rows = self.get_object_history(
                dia_source.get("diaObjectId"),
                limit=limit,
                before_mjd=dia_source.get("midpointMjd", dia_source.get("midpointMjdTai")),
                newest_first=newest_first,
            )
        else:
            db_rows = self.get_object_history(
                dia_source.get("diaObjectId"),
                limit=limit,
                before_mjd=dia_source.get("midpointMjd", dia_source.get("midpointMjdTai")),
                newest_first=newest_first,
            )
            seen_ids = {row.get("diaSourceId") for row in db_rows}
            extra_payload = [
                row for row in payload_history if row.get("diaSourceId") not in seen_ids
            ]
            rows = db_rows + extra_payload

        row_limit = self.history_limit if limit is None else limit
        if row_limit and row_limit > 0:
            return rows[:row_limit]
        return rows

    def count_selected_history(self, alert):
        """Return history count using the configured source selection."""
        dia_source = alert["diaSource"]
        payload_count = len(self.get_payload_history(alert))

        if self.history_mode == "payload":
            return payload_count
        if self.history_mode == "db":
            return self.count_object_history(
                dia_source.get("diaObjectId"),
                before_mjd=dia_source.get("midpointMjd", dia_source.get("midpointMjdTai")),
            )

        db_rows = self.get_object_history(
            dia_source.get("diaObjectId"),
            before_mjd=dia_source.get("midpointMjd", dia_source.get("midpointMjdTai")),
        )
        seen_ids = {row.get("diaSourceId") for row in db_rows}
        extra_payload = sum(
            1 for row in self.get_payload_history(alert) if row.get("diaSourceId") not in seen_ids
        )
        return len(db_rows) + extra_payload
