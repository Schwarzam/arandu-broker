#!/usr/bin/env python3
"""Redis Stream -> enrichment -> Redis Stream worker.

Consumes raw alerts from a Redis consumer group, decodes the Avro payload,
applies a user-supplied enrichment function, then publishes the enriched alert
to a second Redis stream. The source message is only XACK'd after the enriched
message has been written.

Run:
    python3 -m arandu.enricher
    python3 -m arandu.enricher --consumer enricher-2
    python3 -m arandu.enricher --plugin arandu.enrichers.simple_classifier
"""

import argparse
import asyncio
import importlib
import inspect
import io
import os
import json
import logging
import signal
import socket
import sys
import time
from datetime import datetime, timezone

import fastavro
import redis

from arandu import db
from arandu.enrichment import EnrichmentContext, EnrichmentResult, VALID_HISTORY_MODES
from arandu import metrics
from arandu.schema_registry import get_writer_schema

STOP = False


def default_consumer_name(prefix):
    return f"{prefix}-{socket.gethostname()}"


def handle_stop(signum, frame):
    del signum, frame
    global STOP
    STOP = True


signal.signal(signal.SIGINT, handle_stop)
signal.signal(signal.SIGTERM, handle_stop)


def load_plugin(module_name):
    module = importlib.import_module(module_name)
    enrich = getattr(module, "enrich_alert", None)
    if enrich is None or not callable(enrich):
        raise TypeError(f"{module_name!r} must export callable enrich_alert(alert)")
    return module, enrich


def load_plugins(module_names):
    return [load_plugin(name) for name in module_names]


def call_plugin(enrich_alert, alert, context):
    params = inspect.signature(enrich_alert).parameters
    if len(params) >= 2:
        return enrich_alert(alert, context)
    return enrich_alert(alert)


async def await_result(result):
    """Accept both normal and async community plugin functions."""
    if inspect.isawaitable(result):
        return await result
    return result


async def run_plugin(module_name, module, enrich_alert, alerts, context):
    """Run one plugin stage for a decoded Redis batch.

    Community plugins can opt into ``enrich_alert_batch(alerts, context)``.
    A batch model pays its remote/model latency once per micro-batch.  Plugins
    without it retain the original per-alert API; async implementations are
    awaited concurrently while synchronous ones deliberately run in-process so
    existing database-backed plugins keep their connection semantics.
    """
    enrich_batch = getattr(module, "enrich_alert_batch", None)
    if enrich_batch is not None:
        if not callable(enrich_batch):
            raise TypeError(f"{module_name!r}.enrich_alert_batch must be callable")
        results = await await_result(call_plugin(enrich_batch, alerts, context))
        results = list(results)
        if len(results) != len(alerts):
            raise ValueError(
                f"{module_name!r}.enrich_alert_batch returned {len(results)} results "
                f"for {len(alerts)} alerts"
            )
        return [normalize_plugin_result(result) for result in results]

    calls = [call_plugin(enrich_alert, alert, context) for alert in alerts]
    if any(inspect.isawaitable(call) for call in calls):
        return [normalize_plugin_result(result) for result in await asyncio.gather(
            *(await_result(call) for call in calls)
        )]
    return [normalize_plugin_result(result) for result in calls]


def normalize_plugin_result(result):
    """Accept the structured contract and retain compatibility with old plugins."""
    if isinstance(result, EnrichmentResult):
        return result
    if isinstance(result, dict):
        return EnrichmentResult(
            alert=result,
            value=None,
            additionals={"legacy_plugin_result": True},
        )
    raise TypeError("enrich_alert must return EnrichmentResult or a full alert dict")


def plugin_identity(module, module_name):
    return (
        getattr(module, "ENRICHER_NAME", module_name),
        getattr(module, "ENRICHER_VERSION", "unknown"),
    )


def record_plugin_metrics(client, module, module_name, batch_size, elapsed_seconds, failed=False):
    """Record model-stage timing separately from queue-wide enricher totals."""
    name, version = plugin_identity(module, module_name)
    key = metrics.enricher_plugin_key(name)
    elapsed_ms = elapsed_seconds * 1000
    metrics.incr(client, key, "messages", batch_size)
    metrics.incr(client, key, "batches")
    metrics.incr_float(client, key, "elapsed_ms_total", elapsed_ms)
    metrics.set_text(client, key, "last_elapsed_ms", round(elapsed_ms, 3))
    metrics.set_text(client, key, "last_batch_size", batch_size)
    metrics.set_text(client, key, "version", version)
    metrics.set_text(client, key, "batch_capable", hasattr(module, "enrich_alert_batch"))
    delay = getattr(module, "SIMULATED_LATENCY_SECONDS", None)
    if delay is not None:
        metrics.set_text(client, key, "configured_delay_ms", float(delay) * 1000)
    if failed:
        metrics.incr(client, key, "failed_batches")


def encode_avro(schema, alert):
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, schema, alert)
    return buf.getvalue()


def acknowledge_and_delete(client, stream, group, message_ids):
    """Remove source entries after their enriched copies have been published.

    This stream is a single-consumer-group work queue, not a replay archive.
    XACK preserves crash recovery until the downstream XADD succeeds; XDEL then
    releases the binary alert payload from Redis memory.
    """
    client.xack(stream, group, *message_ids)
    return client.xdel(stream, *message_ids)


def drain(client, schema_cache, plugins, context, args, messages):
    """Enrich and publish a Redis batch, retaining failed entries for retry."""
    ack_ids = []
    metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "messages_seen", len(messages))
    decoded = []
    for msg_id, fields in messages:
        try:
            schema_key = fields[b"schema_key"].decode()
            writer_schema = get_writer_schema(client, schema_cache, schema_key)
            alert = fastavro.schemaless_reader(io.BytesIO(fields[b"payload"]), writer_schema)
            metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "messages_decoded")
            decoded.append((msg_id, fields, schema_key, writer_schema, alert))
        except Exception as exc:  # noqa: BLE001
            metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "decode_failed")
            metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "message_failed")
            print(f"ERROR msg {msg_id!r}: {exc}", file=sys.stderr, flush=True)
            continue

    if not decoded:
        return ack_ids

    try:
        enriched_alerts = [row[4] for row in decoded]
        enrichments_by_alert = [[] for _ in decoded]
        for module_name, (module, enrich_alert) in zip(args.plugins, plugins):
            metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "plugin_calls", len(decoded))
            started = time.perf_counter()
            try:
                results = asyncio.run(
                    run_plugin(module_name, module, enrich_alert, enriched_alerts, context)
                )
            except Exception:
                record_plugin_metrics(
                    client, module, module_name, len(decoded), time.perf_counter() - started,
                    failed=True,
                )
                raise
            record_plugin_metrics(
                client, module, module_name, len(decoded), time.perf_counter() - started,
            )
            enricher_name, version = plugin_identity(module, module_name)
            next_alerts = []
            for index, result in enumerate(results):
                if result.alert is None:
                    raise RuntimeError(f"{module_name!r} returned no alert")
                next_alerts.append(result.alert)
                enrichments_by_alert[index].append(
                    {
                        "enricher_name": enricher_name,
                        "version": version,
                        "value": result.value,
                        "additionals": result.additionals,
                    }
                )
            enriched_alerts = next_alerts
    except Exception as exc:  # noqa: BLE001
        metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "plugin_failed")
        metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "message_failed", len(decoded))
        print(f"ERROR enrichment batch ({len(decoded)} alerts): {exc}", file=sys.stderr, flush=True)
        return ack_ids

    for (msg_id, fields, schema_key, writer_schema, _alert), enriched, enrichments in zip(
        decoded, enriched_alerts, enrichments_by_alert
    ):
        try:
            enrichment_payload = json.dumps(enrichments, allow_nan=False).encode("utf-8")
            payload = encode_avro(writer_schema, enriched)
            output_fields = {
                b"schema": fields.get(b"schema", b"rapid.v01_00.alert"),
                b"schema_key": schema_key.encode("utf-8"),
                b"diaSourceId": str(enriched["diaSourceId"]).encode("utf-8"),
                b"created_utc": fields.get(
                    b"created_utc",
                    datetime.now(timezone.utc).isoformat().encode("utf-8"),
                ),
                b"enriched_utc": datetime.now(timezone.utc).isoformat().encode("utf-8"),
                b"enrichments": enrichment_payload,
                b"enrichment_phase": b"fast",
                b"delivery_kind": b"triage",
                b"payload": payload,
            }
            pipe = client.pipeline(transaction=True)
            pipe.xadd(args.output_stream, output_fields)
            if args.slow_output_stream:
                pipe.xadd(args.slow_output_stream, output_fields)
            pipe.execute()
            ack_ids.append(msg_id)
            metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "published_messages")
        except Exception as exc:  # noqa: BLE001
            metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "publish_failed")
            metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "message_failed")
            print(f"ERROR msg {msg_id!r}: {exc}", file=sys.stderr, flush=True)
    return ack_ids


def main():
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--consumer",
        default=default_consumer_name("enricher"),
        help="Unique consumer name",
    )
    parser.add_argument("--batch", type=int, default=50)
    parser.add_argument("--block-ms", type=int, default=5000)
    parser.add_argument("--input-stream", default=db.REDIS_RAW_STREAM)
    parser.add_argument("--output-stream", default=db.REDIS_ENRICHED_STREAM)
    parser.add_argument(
        "--slow-output-stream",
        default=db.REDIS_SLOW_ENRICHMENT_STREAM if db.SLOW_ENRICHMENT_ENABLED else None,
        help="Optional stream for independent slow-enrichment workers",
    )
    parser.add_argument("--group", default=db.REDIS_ENRICH_GROUP)
    parser.add_argument(
        "--min-idle-ms",
        type=int,
        default=60000,
        help="Reclaim messages pending longer than this on startup",
    )
    parser.add_argument(
        "--plugin",
        default="arandu.enrichers.simple_classifier",
        help="Import path exposing enrich_alert(alert)",
    )
    parser.add_argument(
        "--plugins",
        default=None,
        help="Comma-separated ordered plugin import paths; overrides --plugin",
    )
    parser.add_argument(
        "--history-limit",
        type=int,
        default=50,
        help="Default max number of DB history rows a plugin may fetch per alert",
    )
    parser.add_argument(
        "--disable-db-history",
        action="store_true",
        help="Disallow enrichment plugins from reading history from Postgres",
    )
    parser.add_argument(
        "--history-mode",
        choices=sorted(VALID_HISTORY_MODES),
        default="db",
        help="History source for enrichment plugins: payload, db, or both",
    )
    args = parser.parse_args()

    args.plugins = (
        [name.strip() for name in args.plugins.split(",") if name.strip()]
        if args.plugins
        else [args.plugin]
    )
    plugins = load_plugins(args.plugins)
    client = redis.Redis(**db.REDIS, decode_responses=False)
    client.ping()
    metrics.set_runtime(
        client,
        metrics.ENRICHER_METRICS_KEY,
        consumer=args.consumer,
        stream=args.input_stream,
        group=args.group,
    )
    context = EnrichmentContext(
        history_limit=args.history_limit,
        allow_db_history=not args.disable_db_history,
        history_mode=args.history_mode,
    )
    if args.history_mode in {"db", "both"} and not context.allow_db_history:
        raise ValueError("--disable-db-history cannot be combined with --history-mode db/both")
    if context.allow_db_history:
        db.database.connect(reuse_if_open=True)

    try:
        client.xgroup_create(args.input_stream, args.group, id="0", mkstream=True)
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise

    schema_cache = {}
    total = 0

    print(
        f"enricher {args.consumer}: {args.input_stream} -> {args.output_stream} "
        f"(group {args.group}, plugins={','.join(args.plugins)}, history_mode={args.history_mode})",
        flush=True,
    )

    cursor = "0-0"
    while not STOP:
        claimed_cursor, claimed, _ = client.xautoclaim(
            args.input_stream,
            args.group,
            args.consumer,
            min_idle_time=args.min_idle_ms,
            start_id=cursor,
            count=args.batch,
        )
        if claimed:
            ack_ids = drain(client, schema_cache, plugins, context, args, claimed)
            if ack_ids:
                deleted = acknowledge_and_delete(
                    client, args.input_stream, args.group, ack_ids
                )
                total += len(ack_ids)
                metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "acked_messages", len(ack_ids))
                metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "deleted_messages", deleted)
        cursor = claimed_cursor
        if cursor in (b"0-0", "0-0"):
            break

    # A message interrupted during a graceful/forced restart is too recent to
    # be claimed in the startup scan. Recheck it after min_idle_ms rather than
    # leaving it pending until another process restart.
    reclaim_interval_seconds = max(1.0, args.min_idle_ms / 1000)
    next_reclaim_at = time.monotonic() + reclaim_interval_seconds
    while not STOP:
        if time.monotonic() >= next_reclaim_at:
            _cursor, claimed, _ = client.xautoclaim(
                args.input_stream,
                args.group,
                args.consumer,
                min_idle_time=args.min_idle_ms,
                start_id="0-0",
                count=args.batch,
            )
            if claimed:
                ack_ids = drain(client, schema_cache, plugins, context, args, claimed)
                if ack_ids:
                    deleted = acknowledge_and_delete(
                        client, args.input_stream, args.group, ack_ids
                    )
                    total += len(ack_ids)
                    metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "acked_messages", len(ack_ids))
                    metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "deleted_messages", deleted)
            next_reclaim_at = time.monotonic() + reclaim_interval_seconds
        resp = client.xreadgroup(
            args.group,
            args.consumer,
            {args.input_stream: ">"},
            count=args.batch,
            block=args.block_ms,
        )
        if not resp:
            continue
        for _stream, messages in resp:
            ack_ids = drain(client, schema_cache, plugins, context, args, messages)
            if ack_ids:
                deleted = acknowledge_and_delete(
                    client, args.input_stream, args.group, ack_ids
                )
                total += len(ack_ids)
                metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "acked_messages", len(ack_ids))
                metrics.incr(client, metrics.ENRICHER_METRICS_KEY, "deleted_messages", deleted)
                print(f"acked={len(ack_ids)} total={total}", flush=True)

    if not db.database.is_closed():
        db.database.close()
    print(f"stopped total={total}", flush=True)


if __name__ == "__main__":
    main()
