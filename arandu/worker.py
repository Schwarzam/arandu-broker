#!/usr/bin/env python3
"""Redis Stream -> Postgres ingest worker for RAPID alerts (Peewee).

Consumes the Avro-encoded alerts that create_hipoalerts.py pushes onto a Redis
stream, decodes them, and upserts the normalized records into the `arandu`
schema via the Peewee models in models.py.

It uses a Redis *consumer group*, so you can run several workers in parallel and
Redis load-balances the stream across them. Each message is only XACK'd after
its Postgres transaction commits, so a crash re-delivers the message (via
XAUTOCLAIM on the next startup) rather than losing it. Upserts use
ON CONFLICT DO NOTHING, so re-processing the same alert is harmless.

Install:
    pip install redis fastavro peewee psycopg2-binary python-dotenv

Run:
    python3 -m arandu.models          # once, to create the tables
    python3 -m arandu.worker
    python3 -m arandu.worker --consumer worker-2 --batch 100 --no-cutouts
"""

import argparse
import io
import json
import logging
import os
import re
import signal
import socket
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone

import fastavro
import redis

from arandu import db
from arandu import metrics
from arandu import models as m
from arandu.schema_registry import get_writer_schema

STOP = False


def default_consumer_name(prefix):
    return f"{prefix}-{socket.gethostname()}"


def handle_stop(signum, frame):
    global STOP
    STOP = True


signal.signal(signal.SIGINT, handle_stop)
signal.signal(signal.SIGTERM, handle_stop)


def upsert(model, row):
    """Insert a decoded Avro record, ignoring rows whose PK already exists.

    Record keys match the model's field names (both are the Avro field names).
    """
    model.insert(row).on_conflict_ignore().execute()


def upsert_many(model, rows, chunk_size=200):
    """Bulk insert rows for one model, ignoring primary-key conflicts."""
    if not rows:
        return

    pk_name = model._meta.primary_key.name
    deduped = []
    seen = set()
    for row in rows:
        pk_value = row.get(pk_name)
        if pk_value is None:
            # Auto-generated keys (for example enrichment_id) cannot be
            # deduplicated before PostgreSQL assigns them.
            deduped.append(row)
            continue
        if pk_value in seen:
            continue
        seen.add(pk_value)
        deduped.append(row)

    for start in range(0, len(deduped), chunk_size):
        model.insert_many(deduped[start:start + chunk_size]).on_conflict_ignore().execute()


CUTOUTS = (
    ("cutoutDifference", "cutout_difference", "difference"),
    ("cutoutScience", "cutout_science", "science"),
    ("cutoutReference", "cutout_reference", "reference"),
)

SPECIAL_FIELD_MAP = {
    "Omega": "ascending_node",
    "omega": "argument_of_periapsis",
    "M": "mean_anomaly",
    "H": "absolute_magnitude",
    "G": "slope_parameter",
}


def camel_to_snake(name):
    mapped = SPECIAL_FIELD_MAP.get(name)
    if mapped is not None:
        return mapped
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()


COMPAT_FIELD_MAP = {
    # v01 synthetic packets accepted during the migration to native Rally DB
    # names.  New Rally packets already use the left-hand/native names.
    "midpoint_mjd_tai": "midpoint_mjd",
    "time_processed_mjd_tai": "time_processed_mjd",
    "first_dia_source_mjd_tai": "first_dia_source_mjd",
    "last_dia_source_mjd_tai": "last_dia_source_mjd",
    "expid": "exp_id",
    "isdiffpos": "is_negative",
    "qfit": "psf_qfit",
    "cfit": "psf_cfit",
    "redchi": "psf_r_chi2",
    "npixfit": "psf_ndata",
    "template_flux": "ref_flux",
    "template_flux_err": "ref_flux_err",
    "cutout_template": "cutout_reference",
    "pass": "pass_",
}


def normalize_record(model, record):
    normalized = {}
    field_names = set(model._meta.fields.keys())
    for key, value in record.items():
        normalized_key = camel_to_snake(key)
        normalized_key = COMPAT_FIELD_MAP.get(normalized_key, normalized_key)
        if normalized_key not in field_names and normalized_key.endswith("_id"):
            fk_field_name = normalized_key[:-3]
            if fk_field_name in field_names:
                normalized_key = fk_field_name
        if normalized_key in field_names:
            normalized[normalized_key] = value
    return normalized


def parse_optional_timestamp(value):
    if value is None:
        return None
    if isinstance(value, bytes):
        value = value.decode("utf-8")
    if isinstance(value, datetime):
        return value
    return datetime.fromisoformat(value)


def acknowledge_and_delete(client, stream, group, message_ids):
    """Delete queue entries only after their Postgres transaction committed."""
    client.xack(stream, group, *message_ids)
    return client.xdel(stream, *message_ids)


def save_cutout(root, base_url, dia_id, kind, data):
    """Write one FITS cutout to disk and return the URL nginx will serve.

    Layout: <CUTOUT_DIR>/<diaSourceId>/<kind>.fits
    """
    if data is None:
        return None
    obj_dir = os.path.join(root, str(dia_id))
    os.makedirs(obj_dir, exist_ok=True)
    fname = f"{kind}.fits"
    with open(os.path.join(obj_dir, fname), "wb") as f:
        f.write(data)
    return f"{base_url.rstrip('/')}/{dia_id}/{fname}"


def save_cutout_with_stats(root, base_url, dia_id, kind, data, stats):
    """Write a cutout and accumulate measured filesystem work for this batch."""
    if data is None:
        return None
    started = time.perf_counter()
    obj_dir = os.path.join(root, str(dia_id))
    os.makedirs(obj_dir, exist_ok=True)
    fname = f"{kind}.fits"
    with open(os.path.join(obj_dir, fname), "wb") as f:
        f.write(data)
    stats["files"] = stats.get("files", 0) + 1
    stats["bytes"] = stats.get("bytes", 0) + len(data)
    stats["seconds"] = stats.get("seconds", 0.0) + (time.perf_counter() - started)
    return f"{base_url.rstrip('/')}/{dia_id}/{fname}"


def build_alert_rows(alert, save_cutouts, cutout_dir, cutout_base_url, cutout_stats=None):
    """Convert one decoded alert into per-table rows ready for insertion."""
    rows = defaultdict(list)
    enrichment_metadata = alert.pop("_enrichment_metadata", None) or []
    # Internal callers such as the synthetic-data seeder can supply the
    # original emission/ingestion instant.  This is deliberately not part of
    # the Avro packet and is ignored by normal stream ingestion.
    ingested_at = alert.pop("_ingested_at", None)

    obj = alert.get("diaObject")
    if obj is not None:
        object_row = normalize_record(m.DiaObject, obj)
        # Older synthetic packets only carry the centroid fields.
        object_row.setdefault("ra0", object_row.get("ra"))
        object_row.setdefault("dec0", object_row.get("dec"))
        rows[m.DiaObject].append(object_row)

    current_source = dict(alert["diaSource"])
    if obj is not None and "diaObjectId" not in current_source and "diaObjectId" in obj:
        current_source["diaObjectId"] = obj["diaObjectId"]
    current_dia_source = normalize_record(m.DiaSource, current_source)
    rows[m.DiaSource].append(current_dia_source)

    for prev in alert.get("prvDiaSources") or []:
        rows[m.DiaSource].append(normalize_record(m.DiaSource, prev))

    for fs in alert.get("prvDiaForcedSources") or []:
        forced = normalize_record(m.DiaForcedSource, fs)
        if obj is not None and "diaObjectId" in obj:
            forced.setdefault("dia_object", obj["diaObjectId"])
        rows[m.DiaForcedSource].append(forced)

    ss = alert.get("ssSource")
    if ss is not None:
        rows[m.SsSource].append(normalize_record(m.SsSource, ss))

    orb = alert.get("mpc_orbits")
    if orb is not None:
        rows[m.McpOrbits].append(normalize_record(m.McpOrbits, orb))

    dia_id = alert["diaSourceId"]
    if "cutoutReference" not in alert and "cutoutTemplate" in alert:
        alert = dict(alert)
        alert["cutoutReference"] = alert.get("cutoutTemplate")
    alert_row = {
        "dia_source": dia_id,
        "ss_matches": alert.get("ssMatches"),
        "ref_star_matches": alert.get("refStarMatches"),
        "ref_galaxy_matches": alert.get("refGalaxyMatches"),
        "ned_matches": alert.get("nedMatches"),
        "lvs_matches": alert.get("lvsMatches"),
        "gaia_matches": alert.get("gaiaMatches"),
    }
    if ingested_at is not None:
        alert_row["ingested_at"] = ingested_at
    for payload_field, column_field, kind in CUTOUTS:
        if save_cutouts:
            if cutout_stats is None:
                alert_row[column_field] = save_cutout(
                    cutout_dir, cutout_base_url, dia_id, kind, alert.get(payload_field)
                )
            else:
                alert_row[column_field] = save_cutout_with_stats(
                    cutout_dir, cutout_base_url, dia_id, kind,
                    alert.get(payload_field), cutout_stats,
                )
        else:
            alert_row[column_field] = None
    rows[m.Alert].append(alert_row)
    for metadata in enrichment_metadata:
        rows[m.Enrichment].append({"dia_source": dia_id, **metadata})
    return rows


def ingest_batch(alerts, save_cutouts, cutout_dir, cutout_base_url, cutout_stats=None):
    """Write a decoded alert batch in one transaction using bulk inserts."""
    batched_rows = defaultdict(list)
    for alert in alerts:
        alert_rows = build_alert_rows(
            alert, save_cutouts, cutout_dir, cutout_base_url, cutout_stats
        )
        for model, rows in alert_rows.items():
            batched_rows[model].extend(rows)

    with db.database.atomic():
        for model in (
            m.DiaObject,
            m.DiaSource,
            m.DiaForcedSource,
            m.McpOrbits,
            m.Alert,
            m.SsSource,
            m.Enrichment,
        ):
            upsert_many(model, batched_rows.get(model, ()))


def ingest_alert(alert, save_cutouts, cutout_dir, cutout_base_url):
    """Write one decoded alert and all of its nested records in one txn."""
    ingest_batch([alert], save_cutouts, cutout_dir, cutout_base_url)


def connect_database():
    """Connect with a bounded server-side query duration for ingest work."""
    db.database.connect(reuse_if_open=True)
    # This is an integer parsed from configuration, not user-supplied SQL.
    db.database.execute_sql(f"SET statement_timeout = {db.PG_STATEMENT_TIMEOUT_MS}")


def is_connection_failure(exc):
    message = str(exc).lower()
    return any(marker in message for marker in (
        "timeout reading from socket", "connection", "server closed", "terminating connection",
    ))


def reconnect_database():
    try:
        if not db.database.is_closed():
            db.database.close()
        connect_database()
    except Exception as exc:  # noqa: BLE001 - next consumer loop will try again
        print(f"ERROR database reconnect: {exc}", file=sys.stderr, flush=True)


def decode_message(r, schema_cache, fields):
    schema_key = fields[b"schema_key"].decode()
    writer_schema = get_writer_schema(r, schema_cache, schema_key)
    provenance = {
        "event_id": fields.get(b"diaSourceId", b"").decode(),
        "schema_key": schema_key,
        "produced_at": fields.get(b"created_utc", b"").decode(),
        "enriched_at": fields.get(b"enriched_utc", b"").decode(),
        "delivery_enqueued_at": fields.get(b"delivery_enqueued_utc", b"").decode(),
        "enrichment_phase": fields.get(b"enrichment_phase", b"").decode(),
        "delivery_kind": fields.get(b"delivery_kind", b"").decode(),
    }
    if db.ARANDU_RUN_ID:
        provenance["run_id"] = db.ARANDU_RUN_ID
    return {
        "alert": fastavro.schemaless_reader(io.BytesIO(fields[b"payload"]), writer_schema),
        "metadata": decode_enrichment_metadata(fields),
        "provenance": {key: value for key, value in provenance.items() if value},
    }


def decode_enrichment_metadata(fields):
    """Decode the structured model result stored beside the Avro payload."""
    payload = fields.get(b"enrichments")
    if payload is None:
        return []
    enriched_at = parse_optional_timestamp(fields.get(b"enriched_utc"))
    return [
        {
            "enricher_name": result["enricher_name"],
            "version": result["version"],
            "value": result.get("value"),
            "additionals": result.get("additionals") or {},
            "enriched_at": enriched_at,
        }
        for result in json.loads(payload)
    ]


def publish_alerts(r, speaker, decoded):
    """Send committed alerts to the final service before Redis ACKs them."""
    if speaker is None or not decoded:
        return
    alerts = [payload["alert"] for _, payload in decoded]
    metrics.incr(r, metrics.SPEAKER_METRICS_KEY, "messages_seen", len(alerts))
    metrics.incr(r, metrics.SPEAKER_METRICS_KEY, "publish_attempted", len(alerts))
    try:
        records = [
            {
                "alert": payload["alert"],
                "metadata": payload["metadata"],
                "provenance": payload.get("provenance", {}),
            }
            for _, payload in decoded
        ]
        # Retain compatibility with custom Speaker implementations while the
        # built-in speaker uses metadata-aware category routing.
        if hasattr(speaker, "publish_routed_batch"):
            accepted = speaker.publish_routed_batch(records)
        else:
            accepted = speaker.publish_batch(alerts)
    except Exception:  # noqa: BLE001 - leave all messages pending for redelivery
        metrics.incr(r, metrics.SPEAKER_METRICS_KEY, "publish_failed")
        raise
    metrics.incr(r, metrics.SPEAKER_METRICS_KEY, "published_messages", accepted)
    metrics.incr(
        r,
        metrics.SPEAKER_METRICS_KEY,
        "published_batches",
        getattr(speaker, "last_publish_batches", (len(alerts) + speaker.chunk_size - 1) // speaker.chunk_size),
    )


def enqueue_delivery(r, delivery_stream, messages):
    """Durably copy accepted enriched-stream entries to final delivery."""
    if not messages:
        return
    pipe = r.pipeline(transaction=True)
    for _msg_id, fields in messages:
        # Copy the original Avro payload and enrichment sidecar verbatim.  This
        # lets the delivery worker decode exactly the same contract as ingest.
        delivery_fields = dict(fields)
        delivery_fields[b"delivery_enqueued_utc"] = datetime.now(timezone.utc).isoformat().encode("utf-8")
        pipe.xadd(delivery_stream, delivery_fields)
    pipe.execute()


def drain(r, schema_cache, args, messages, speaker=None, delivery_stream=None):
    """Decode + insert a batch of (msg_id, fields); return ids to ACK."""
    decoded = []
    ack_ids = []
    metrics.incr(r, metrics.INGEST_METRICS_KEY, "messages_seen", len(messages))
    for msg_id, fields in messages:
        try:
            decoded.append((msg_id, decode_message(r, schema_cache, fields)))
            metrics.incr(r, metrics.INGEST_METRICS_KEY, "messages_decoded")
        except Exception as exc:  # noqa: BLE001 - keep worker alive, leave msg pending
            metrics.incr(r, metrics.INGEST_METRICS_KEY, "decode_failed")
            print(f"ERROR msg {msg_id!r}: {exc}", file=sys.stderr, flush=True)

    if not decoded:
        return ack_ids

    inserted = []
    cutout_stats = {}
    try:
        ingest_batch(
            [payload["alert"] | {"_enrichment_metadata": payload["metadata"]} for _, payload in decoded],
            args.save_cutouts,
            args.cutout_dir,
            args.cutout_base_url,
            cutout_stats,
        )
        inserted = decoded
        metrics.incr(r, metrics.INGEST_METRICS_KEY, "inserted_messages", len(inserted))
        if cutout_stats:
            metrics.incr(r, metrics.INGEST_METRICS_KEY, "cutout_files", cutout_stats["files"])
            metrics.incr(r, metrics.INGEST_METRICS_KEY, "cutout_bytes", cutout_stats["bytes"])
            metrics.incr_float(r, metrics.INGEST_METRICS_KEY, "cutout_write_seconds", cutout_stats["seconds"])
    except Exception as exc:  # noqa: BLE001 - isolate bad rows without dropping the batch
        metrics.incr(r, metrics.INGEST_METRICS_KEY, "batch_insert_failed")
        print(
            f"ERROR batch insert ({len(decoded)} alerts): {exc}; falling back to per-alert inserts",
            file=sys.stderr,
            flush=True,
        )
        # A network/server failure invalidates the whole connection.  Per-row
        # fallback on that same connection makes the worker appear alive while
        # it stops draining the stream. Reconnect and leave the complete batch
        # pending for the normal reclaim path instead.
        if is_connection_failure(exc):
            metrics.incr(r, metrics.INGEST_METRICS_KEY, "database_connection_failed")
            reconnect_database()
            return ack_ids
        for msg_id, payload in decoded:
            try:
                ingest_alert(
                    payload["alert"] | {"_enrichment_metadata": payload["metadata"]},
                    args.save_cutouts,
                    args.cutout_dir,
                    args.cutout_base_url,
                )
                inserted.append((msg_id, payload))
                metrics.incr(r, metrics.INGEST_METRICS_KEY, "inserted_messages")
            except Exception as single_exc:  # noqa: BLE001 - keep worker alive, leave msg pending
                metrics.incr(r, metrics.INGEST_METRICS_KEY, "message_insert_failed")
                print(f"ERROR msg {msg_id!r}: {single_exc}", file=sys.stderr, flush=True)
    if delivery_stream:
        try:
            # This happens only after the database transaction commits.  A
            # delivery outage can therefore never stall database ingestion.
            inserted_ids = {item_id for item_id, _payload in inserted}
            enqueue_delivery(r, delivery_stream, [
                (msg_id, fields) for msg_id, fields in messages if msg_id in inserted_ids
            ])
        except Exception as exc:  # noqa: BLE001 - retain source messages for retry
            print(f"ERROR enqueue final delivery ({len(inserted)} alerts): {exc}", file=sys.stderr, flush=True)
            return ack_ids
    else:
        try:
            publish_alerts(r, speaker, inserted)
        except Exception as exc:  # noqa: BLE001 - retain Redis messages for retry
            print(f"ERROR final alert publish ({len(inserted)} alerts): {exc}", file=sys.stderr, flush=True)
            return ack_ids

    ack_ids.extend(msg_id for msg_id, _ in inserted)
    return ack_ids


def main():
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--consumer",
        default=default_consumer_name("worker"),
        help="Unique consumer name",
    )
    parser.add_argument("--batch", type=int, default=50)
    parser.add_argument("--block-ms", type=int, default=5000)
    parser.add_argument("--stream", default=db.REDIS_ENRICHED_STREAM)
    parser.add_argument("--group", default=db.REDIS_INGEST_GROUP)
    parser.add_argument("--min-idle-ms", type=int, default=60000,
                        help="Reclaim messages pending longer than this on startup")
    parser.add_argument("--cutout-dir", default=db.CUTOUT_DIR)
    parser.add_argument("--cutout-base-url", default=db.CUTOUT_BASE_URL)
    cut = parser.add_mutually_exclusive_group()
    cut.add_argument("--save-cutouts", dest="save_cutouts", action="store_true",
                     default=db.SAVE_CUTOUTS, help="Write FITS cutouts to disk (default)")
    cut.add_argument("--no-cutouts", dest="save_cutouts", action="store_false",
                     help="Discard incoming cutouts; store NULL paths")
    speak = parser.add_mutually_exclusive_group()
    speak.add_argument(
        "--speak",
        dest="speak",
        action="store_true",
        default=db.SPEAKER_ENABLED,
        help="Publish committed alerts to the configured bulk alert endpoint",
    )
    speak.add_argument(
        "--no-speak",
        dest="speak",
        action="store_false",
        help="Do not run the final external alert-delivery stage",
    )
    args = parser.parse_args()

    if args.save_cutouts:
        os.makedirs(args.cutout_dir, exist_ok=True)

    r = redis.Redis(**db.REDIS, decode_responses=False)
    r.ping()
    metrics.set_runtime(
        r,
        metrics.INGEST_METRICS_KEY,
        consumer=args.consumer,
        stream=args.stream,
        group=args.group,
    )
    metrics.set_text(r, metrics.SPEAKER_METRICS_KEY, "enabled", args.speak)
    delivery_stream = db.REDIS_DELIVERY_STREAM if args.speak else None

    # Create the consumer group (idempotent).
    try:
        r.xgroup_create(args.stream, args.group, id="0", mkstream=True)
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise

    connect_database()
    schema_cache = {}
    total = 0

    cutout_mode = f"disk:{args.cutout_dir}" if args.save_cutouts else "disabled"
    print(
        f"worker {args.consumer}: {args.stream} -> {db.SCHEMA} "
        f"(group {args.group}, cutouts={cutout_mode}, delivery={delivery_stream or 'disabled'})",
        flush=True,
    )

    # Reclaim any messages a previous run left pending (crashed mid-insert).
    cursor = "0-0"
    while not STOP:
        claimed_cursor, claimed, _ = r.xautoclaim(
            args.stream, args.group, args.consumer,
            min_idle_time=args.min_idle_ms, start_id=cursor, count=args.batch,
        )
        if claimed:
            ack_ids = drain(r, schema_cache, args, claimed, delivery_stream=delivery_stream)
            if ack_ids:
                deleted = acknowledge_and_delete(r, args.stream, args.group, ack_ids)
                total += len(ack_ids)
                metrics.incr(r, metrics.INGEST_METRICS_KEY, "acked_messages", len(ack_ids))
                metrics.incr(r, metrics.INGEST_METRICS_KEY, "deleted_messages", deleted)
        cursor = claimed_cursor
        if cursor in (b"0-0", "0-0"):
            break

    # Main consume loop: only new (never-delivered) messages.
    reclaim_interval_seconds = max(1.0, args.min_idle_ms / 1000)
    next_reclaim_at = time.monotonic() + reclaim_interval_seconds
    while not STOP:
        if time.monotonic() >= next_reclaim_at:
            _cursor, claimed, _ = r.xautoclaim(
                args.stream,
                args.group,
                args.consumer,
                min_idle_time=args.min_idle_ms,
                start_id="0-0",
                count=args.batch,
            )
            if claimed:
                ack_ids = drain(r, schema_cache, args, claimed, delivery_stream=delivery_stream)
                if ack_ids:
                    deleted = acknowledge_and_delete(r, args.stream, args.group, ack_ids)
                    total += len(ack_ids)
                    metrics.incr(r, metrics.INGEST_METRICS_KEY, "acked_messages", len(ack_ids))
                    metrics.incr(r, metrics.INGEST_METRICS_KEY, "deleted_messages", deleted)
            next_reclaim_at = time.monotonic() + reclaim_interval_seconds
        resp = r.xreadgroup(
            args.group, args.consumer,
            {args.stream: ">"},
            count=args.batch, block=args.block_ms,
        )
        if not resp:
            continue
        for _stream, messages in resp:
            ack_ids = drain(r, schema_cache, args, messages, delivery_stream=delivery_stream)
            if ack_ids:
                deleted = acknowledge_and_delete(r, args.stream, args.group, ack_ids)
                total += len(ack_ids)
                metrics.incr(r, metrics.INGEST_METRICS_KEY, "acked_messages", len(ack_ids))
                metrics.incr(r, metrics.INGEST_METRICS_KEY, "deleted_messages", deleted)
                print(f"acked={len(ack_ids)} total={total}", flush=True)

    db.database.close()
    print(f"stopped total={total}", flush=True)


if __name__ == "__main__":
    main()
