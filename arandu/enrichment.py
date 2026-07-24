"""Helpers for enrichment plugins."""

from peewee import fn

from arandu import db
from arandu import models as m


class EnrichmentContext:
    """Controlled access to shared resources for enrichment plugins."""

    def __init__(self, history_limit=50, allow_db_history=True):
        self.history_limit = history_limit
        self.allow_db_history = allow_db_history

    def _ensure_db(self):
        if db.database.is_closed():
            db.database.connect(reuse_if_open=True)

    def get_alert_row(self, dia_source_id):
        """Return the alert row for a diaSourceId, or None if missing."""
        if not self.allow_db_history:
            raise RuntimeError("DB history access is disabled")
        self._ensure_db()
        return (
            m.Alert.select()
            .where(m.Alert.diaSourceId == dia_source_id)
            .dicts()
            .first()
        )

    def get_dia_source(self, dia_source_id):
        """Return one dia_source row by ID, or None if missing."""
        if not self.allow_db_history:
            raise RuntimeError("DB history access is disabled")
        self._ensure_db()
        return (
            m.DiaSource.select()
            .where(m.DiaSource.diaSourceId == dia_source_id)
            .dicts()
            .first()
        )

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
        query = m.DiaSource.select().where(m.DiaSource.diaObjectId == dia_object_id)
        if before_mjd is not None:
            query = query.where(m.DiaSource.midpointMjdTai < before_mjd)
        order = m.DiaSource.midpointMjdTai.desc() if newest_first else m.DiaSource.midpointMjdTai.asc()
        query = query.order_by(order)
        if row_limit and row_limit > 0:
            query = query.limit(row_limit)
        return list(query.dicts())

    def count_object_history(self, dia_object_id, *, before_mjd=None):
        """Return the number of dia_source rows for one diaObjectId."""
        if not self.allow_db_history:
            raise RuntimeError("DB history access is disabled")
        if dia_object_id is None:
            return 0

        self._ensure_db()
        query = m.DiaSource.select(fn.COUNT(m.DiaSource.diaSourceId)).where(
            m.DiaSource.diaObjectId == dia_object_id
        )
        if before_mjd is not None:
            query = query.where(m.DiaSource.midpointMjdTai < before_mjd)
        return query.scalar() or 0
