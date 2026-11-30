"""Persist late enrichment results and enqueue an alert update for delivery."""

import argparse
import signal
import sys
from datetime import datetime, timezone

import redis

from arandu import db
from arandu import models as m
from arandu.worker import (
    acknowledge_and_delete, decode_message, default_consumer_name, enqueue_delivery,
)

STOP = False


def handle_stop(_signum, _frame):
    global STOP
    STOP = True


signal.signal(signal.SIGINT, handle_stop)
signal.signal(signal.SIGTERM, handle_stop)


def upsert_results(dia_source_id, results):
    """Replace the current value for an idempotent source/model/version key."""
    with db.database.atomic():
        for result in results:
            # Keep model completion (`enriched_at`) separate from the time at
            # which this result became queryable in PostgreSQL.  The latter is
            # required for end-to-end late-delivery measurements.
            additionals = dict(result.get("additionals") or {})
            additionals["persisted_utc"] = datetime.now(timezone.utc).isoformat()
            row = {
                "dia_source": dia_source_id,
                "result_key": f"{dia_source_id}:{result['enricher_name']}:{result['version']}",
                **result,
                "additionals": additionals,
            }
            m.Enrichment.insert(row).on_conflict(
                conflict_target=(m.Enrichment.result_key,),
                update={
                    m.Enrichment.value: result.get("value"),
                    m.Enrichment.additionals: result.get("additionals") or {},
                    m.Enrichment.enriched_at: result.get("enriched_at"),
                },
            ).execute()


def drain(client, cache, args, messages):
    decoded = []
    for msg_id, fields in messages:
        try:
            decoded.append((msg_id, fields, decode_message(client, cache, fields)))
        except Exception as exc:  # noqa: BLE001
            print(f"ERROR late-result decode {msg_id!r}: {exc}", file=sys.stderr, flush=True)
    inserted = []
    for msg_id, fields, payload in decoded:
        try:
            upsert_results(payload["alert"]["diaSourceId"], payload["metadata"])
            inserted.append((msg_id, fields))
        except Exception as exc:  # noqa: BLE001
            # Leave the result pending when the fast ingest has not committed yet.
            print(f"ERROR late-result upsert {msg_id!r}: {exc}", file=sys.stderr, flush=True)
    if args.delivery_stream and inserted:
        try:
            enqueue_delivery(client, args.delivery_stream, inserted)
        except Exception as exc:  # noqa: BLE001
            print(f"ERROR late-result delivery enqueue: {exc}", file=sys.stderr, flush=True)
            return []
    return [msg_id for msg_id, _fields in inserted]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--consumer", default=default_consumer_name("enrichment-result"))
    parser.add_argument("--stream", default=db.REDIS_ENRICHMENT_RESULT_STREAM)
    parser.add_argument("--group", default=db.REDIS_ENRICHMENT_RESULT_GROUP)
    parser.add_argument("--batch", type=int, default=50)
    parser.add_argument("--block-ms", type=int, default=5000)
    parser.add_argument("--min-idle-ms", type=int, default=60000)
    parser.add_argument("--delivery-stream", default=db.REDIS_DELIVERY_STREAM if db.SPEAKER_ENABLED else None)
    args = parser.parse_args()
    client = redis.Redis(**db.REDIS, decode_responses=False)
    try:
        client.xgroup_create(args.stream, args.group, id="0", mkstream=True)
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise
    db.database.connect(reuse_if_open=True)
    cache = {}
    while not STOP:
        _cursor, claimed, _deleted = client.xautoclaim(
            args.stream, args.group, args.consumer, args.min_idle_ms, "0-0", count=args.batch,
        )
        messages = claimed
        if not messages:
            response = client.xreadgroup(args.group, args.consumer, {args.stream: ">"},
                                         count=args.batch, block=args.block_ms)
            messages = response[0][1] if response else []
        ids = drain(client, cache, args, messages)
        if ids:
            acknowledge_and_delete(client, args.stream, args.group, ids)


if __name__ == "__main__":
    main()
