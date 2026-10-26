#!/usr/bin/env python3
"""Report Redis and PostgreSQL state for the asynchronous enrichment branch."""

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import redis

from arandu import db
from arandu import models as m


def group_state(client, stream):
    try:
        groups = client.xinfo_groups(stream)
    except redis.ResponseError:
        groups = []
    def value(row, key, default=None):
        return row.get(key, row.get(key.encode(), default))

    return [
        {
            "name": value(row, "name").decode()
            if isinstance(value(row, "name"), bytes) else value(row, "name"),
            "pending": value(row, "pending"),
            "lag": value(row, "lag"),
        }
        for row in groups
    ]


def main():
    client = redis.Redis(**db.REDIS, decode_responses=False)
    streams = {
        "fast_input": db.REDIS_ENRICHED_STREAM,
        "slow_work": db.REDIS_SLOW_ENRICHMENT_STREAM,
        "late_results": db.REDIS_ENRICHMENT_RESULT_STREAM,
        "delivery": db.REDIS_DELIVERY_STREAM,
    }
    streams.update({
        f"slow_target_{name}": f"{db.REDIS_SLOW_TARGET_PREFIX}{name}"
        for name in db.SLOW_ENRICHMENT_TARGETS
    })
    report = {"streams": {}}
    for name, stream in streams.items():
        report["streams"][name] = {
            "name": stream,
            "length": client.xlen(stream),
            "groups": group_state(client, stream),
        }

    db.database.connect(reuse_if_open=True)
    try:
        report["database"] = {
            "all_enrichments": m.Enrichment.select().count(),
            "late_enrichments": (
                m.Enrichment.select().where(m.Enrichment.result_key.is_null(False)).count()
            ),
            "recent_late_results": list(
                m.Enrichment.select(
                    m.Enrichment.dia_source,
                    m.Enrichment.enricher_name,
                    m.Enrichment.version,
                    m.Enrichment.result_key,
                    m.Enrichment.enriched_at,
                )
                .where(m.Enrichment.result_key.is_null(False))
                .order_by(m.Enrichment.enriched_at.desc())
                .limit(10)
                .dicts()
            ),
        }
    finally:
        db.database.close()
    print(json.dumps(report, default=str, indent=2))


if __name__ == "__main__":
    main()
