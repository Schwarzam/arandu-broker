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
import os
import signal
import socket
import sys

import fastavro
import redis

from arandu import db
from arandu import models as m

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


CUTOUTS = (
    ("cutoutDifference", "difference"),
    ("cutoutScience", "science"),
    ("cutoutTemplate", "template"),
)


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


def ingest_alert(alert, save_cutouts, cutout_dir, cutout_base_url):
    """Write one decoded alert and all of its nested records in one txn."""
    with db.database.atomic():
        obj = alert.get("diaObject")
        if obj is not None:
            upsert(m.DiaObject, obj)

        upsert(m.DiaSource, alert["diaSource"])

        for prev in alert.get("prvDiaSources") or []:
            upsert(m.DiaSource, prev)

        for fs in alert.get("prvDiaForcedSources") or []:
            upsert(m.DiaForcedSource, fs)

        ss = alert.get("ssSource")
        if ss is not None:
            upsert(m.SsSource, ss)

        orb = alert.get("mpc_orbits")
        if orb is not None:
            upsert(m.McpOrbits, orb)

        dia_id = alert["diaSourceId"]
        alert_row = {
            "diaSourceId": dia_id,
            "observation_reason": alert.get("observation_reason"),
            "target_name": alert.get("target_name"),
        }
        for field, kind in CUTOUTS:
            if save_cutouts:
                alert_row[field] = save_cutout(
                    cutout_dir, cutout_base_url, dia_id, kind, alert.get(field)
                )
            else:
                alert_row[field] = None
        upsert(m.Alert, alert_row)


def get_writer_schema(r, cache, schema_key):
    """Fetch (and cache) the Avro writer schema the producer stored in Redis."""
    if schema_key not in cache:
        raw = r.get(schema_key)
        if raw is None:
            raise RuntimeError(f"Avro schema not found at Redis key {schema_key!r}")
        cache[schema_key] = json.loads(raw)
    return cache[schema_key]


def process_message(r, schema_cache, args, fields):
    schema_key = fields[b"schema_key"].decode()
    writer_schema = get_writer_schema(r, schema_cache, schema_key)
    alert = fastavro.schemaless_reader(io.BytesIO(fields[b"payload"]), writer_schema)
    ingest_alert(alert, args.save_cutouts, args.cutout_dir, args.cutout_base_url)


def drain(r, schema_cache, args, messages):
    """Decode + insert a batch of (msg_id, fields); return ids to ACK."""
    ack_ids = []
    for msg_id, fields in messages:
        try:
            process_message(r, schema_cache, args, fields)
            ack_ids.append(msg_id)
        except Exception as exc:  # noqa: BLE001 - keep worker alive, leave msg pending
            print(f"ERROR msg {msg_id!r}: {exc}", file=sys.stderr, flush=True)
    return ack_ids


def main():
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
    args = parser.parse_args()

    if args.save_cutouts:
        os.makedirs(args.cutout_dir, exist_ok=True)

    r = redis.Redis(**db.REDIS, decode_responses=False)
    r.ping()

    # Create the consumer group (idempotent).
    try:
        r.xgroup_create(args.stream, args.group, id="0", mkstream=True)
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise

    db.database.connect()
    schema_cache = {}
    total = 0

    cutout_mode = f"disk:{args.cutout_dir}" if args.save_cutouts else "disabled"
    print(
        f"worker {args.consumer}: {args.stream} -> {db.SCHEMA} "
        f"(group {args.group}, cutouts={cutout_mode})",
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
            ack_ids = drain(r, schema_cache, args, claimed)
            if ack_ids:
                r.xack(args.stream, args.group, *ack_ids)
                total += len(ack_ids)
        cursor = claimed_cursor
        if cursor in (b"0-0", "0-0"):
            break

    # Main consume loop: only new (never-delivered) messages.
    while not STOP:
        resp = r.xreadgroup(
            args.group, args.consumer,
            {args.stream: ">"},
            count=args.batch, block=args.block_ms,
        )
        if not resp:
            continue
        for _stream, messages in resp:
            ack_ids = drain(r, schema_cache, args, messages)
            if ack_ids:
                r.xack(args.stream, args.group, *ack_ids)
                total += len(ack_ids)
                print(f"acked={len(ack_ids)} total={total}", flush=True)

    db.database.close()
    print(f"stopped total={total}", flush=True)


if __name__ == "__main__":
    main()
