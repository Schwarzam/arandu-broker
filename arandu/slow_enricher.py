"""Independent slow-model worker: queued alert -> late enrichment result."""

import argparse
import asyncio
import io
import json
import signal
import sys
from datetime import datetime, timezone

import fastavro
import redis

from arandu import db
from arandu.enricher import (
    acknowledge_and_delete, default_consumer_name, load_plugins, plugin_identity,
    run_plugin,
)
from arandu.enrichment import EnrichmentContext, VALID_HISTORY_MODES
from arandu.schema_registry import get_writer_schema

STOP = False


def handle_stop(_signum, _frame):
    global STOP
    STOP = True


signal.signal(signal.SIGINT, handle_stop)
signal.signal(signal.SIGTERM, handle_stop)


def drain(client, cache, plugins, context, args, messages):
    decoded = []
    for msg_id, fields in messages:
        try:
            schema_key = fields[b"schema_key"].decode()
            schema = get_writer_schema(client, cache, schema_key)
            alert = fastavro.schemaless_reader(io.BytesIO(fields[b"payload"]), schema)
            decoded.append((msg_id, fields, schema_key, schema, alert))
        except Exception as exc:  # noqa: BLE001
            print(f"ERROR slow decode {msg_id!r}: {exc}", file=sys.stderr, flush=True)
    if not decoded:
        return []
    try:
        alerts = [row[4] for row in decoded]
        metadata = [[] for _ in alerts]
        for module_name, (module, enrich_alert) in zip(args.plugins, plugins):
            results = asyncio.run(run_plugin(module_name, module, enrich_alert, alerts, context))
            name, version = plugin_identity(module, module_name)
            for index, result in enumerate(results):
                metadata[index].append({
                    "enricher_name": name,
                    "version": version,
                    "value": result.value,
                    "additionals": result.additionals,
                })
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR slow enrichment batch: {exc}", file=sys.stderr, flush=True)
        return []

    acknowledged = []
    for (msg_id, fields, schema_key, schema, alert), results in zip(decoded, metadata):
        try:
            payload = io.BytesIO()
            fastavro.schemaless_writer(payload, schema, alert)
            client.xadd(args.output_stream, {
                b"schema": fields.get(b"schema", b"rapid.v01_00.alert"),
                b"schema_key": schema_key.encode(),
                b"diaSourceId": str(alert["diaSourceId"]).encode(),
                b"created_utc": fields.get(b"created_utc", b""),
                b"enriched_utc": datetime.now(timezone.utc).isoformat().encode(),
                b"enrichments": json.dumps(results, allow_nan=False).encode(),
                b"enrichment_phase": b"slow",
                b"delivery_kind": b"enrichment_update",
                b"payload": payload.getvalue(),
            })
            acknowledged.append(msg_id)
        except Exception as exc:  # noqa: BLE001
            print(f"ERROR slow publish {msg_id!r}: {exc}", file=sys.stderr, flush=True)
    return acknowledged


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--consumer", default=default_consumer_name("slow-enricher"))
    parser.add_argument("--stream", default=db.REDIS_SLOW_ENRICHMENT_STREAM)
    parser.add_argument("--output-stream", default=db.REDIS_ENRICHMENT_RESULT_STREAM)
    parser.add_argument("--group", default=db.REDIS_SLOW_ENRICH_GROUP)
    parser.add_argument("--plugins", required=True, help="Comma-separated slow plugin paths")
    parser.add_argument("--batch", type=int, default=50)
    parser.add_argument("--block-ms", type=int, default=5000)
    parser.add_argument("--min-idle-ms", type=int, default=60000)
    parser.add_argument("--history-limit", type=int, default=50)
    parser.add_argument("--history-mode", choices=sorted(VALID_HISTORY_MODES), default="db")
    args = parser.parse_args()
    args.plugins = [name.strip() for name in args.plugins.split(",") if name.strip()]
    if not args.plugins:
        raise ValueError("--plugins must name at least one slow plugin")
    client = redis.Redis(**db.REDIS, decode_responses=False)
    try:
        client.xgroup_create(args.stream, args.group, id="0", mkstream=True)
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise
    plugins = load_plugins(args.plugins)
    context = EnrichmentContext(args.history_limit, history_mode=args.history_mode)
    db.database.connect(reuse_if_open=True)
    cache = {}
    while not STOP:
        try:
            _cursor, claimed, _deleted = client.xautoclaim(
                args.stream, args.group, args.consumer, args.min_idle_ms, "0-0", count=args.batch,
            )
        except redis.ResponseError as exc:
            # Redis may remove an empty stream and its consumer group after
            # the last entry is XDEL'd. Recreate the queue/group before the
            # next read instead of letting the worker restart-loop forever.
            if "NOGROUP" not in str(exc):
                raise
            try:
                client.xgroup_create(args.stream, args.group, id="0", mkstream=True)
            except redis.ResponseError as recreate_exc:
                if "BUSYGROUP" not in str(recreate_exc):
                    raise
            continue
        messages = claimed
        if not messages:
            try:
                response = client.xreadgroup(args.group, args.consumer, {args.stream: ">"},
                                             count=args.batch, block=args.block_ms)
            except redis.ResponseError as exc:
                if "NOGROUP" not in str(exc):
                    raise
                try:
                    client.xgroup_create(args.stream, args.group, id="0", mkstream=True)
                except redis.ResponseError as recreate_exc:
                    if "BUSYGROUP" not in str(recreate_exc):
                        raise
                continue
            messages = response[0][1] if response else []
        ids = drain(client, cache, plugins, context, args, messages)
        if ids:
            acknowledge_and_delete(client, args.stream, args.group, ids)


if __name__ == "__main__":
    main()
