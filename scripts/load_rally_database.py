#!/usr/bin/env python3
"""Load a Roman RAPID Rally archive directly into Postgres.

This bypasses Redis and the producer.  The normalized Arandu rows are written
through ``worker.ingest_batch`` and the original schemaless Avro packet is
also retained in ``arandu.rally_alert``.  The latter is important because the
Rally packet contains fields which do not have columns in the current Arandu
schema.

Example:
    python3 scripts/load_rally_database.py \
        --rally-root /data/rapid-rally --dataset cosmos \
        --cutout-dir /mnt/data/arandu/cutouts
"""

import argparse
import io
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import fastavro

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from arandu import db
from arandu import models as m
from arandu.producer import DEFAULT_RALLY_ROOT
from arandu.worker import ingest_batch, normalize_record


def mjd_to_datetime(mjd):
    if mjd is None:
        return None
    return datetime.fromtimestamp((float(mjd) - 40587.0) * 86400.0, tz=timezone.utc)


def get(record, *names):
    for name in names:
        if name in record and record[name] is not None:
            return record[name]
    return None


def json_safe(value):
    """Make decoded Avro data JSON-compatible without duplicating FITS bytes."""
    if isinstance(value, bytes):
        return {"__bytes__": len(value)}
    if isinstance(value, dict):
        return {str(k): json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(v) for v in value]
    return value


def native_payload(schema, alert):
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, schema, alert)
    return buffer.getvalue()


def source_for_arandu(source):
    """Translate Rally v00.10 names to the existing v01-shaped DB columns."""
    if not source:
        return None
    result = dict(source)
    aliases = {
        "expId": "expid",
        "midpointMjd": "midpointMjdTai",  # Rally is UTC; retained numerically.
        "timeProcessedMjd": "timeProcessedMjdTai",
        "isNegative": "isdiffpos",
    }
    for old, new in aliases.items():
        if old in result and new not in result:
            result[new] = (not result[old]) if old == "isNegative" else result[old]
    return result


def object_for_arandu(obj):
    if not obj:
        return None
    result = dict(obj)
    for old, new in {
        "firstDiaSourceMjd": "firstDiaSourceMjdTai",
        "lastDiaSourceMjd": "lastDiaSourceMjdTai",
        "validityStartMjd": "validityStartMjdTai",
    }.items():
        if old in result and new not in result:
            result[new] = result[old]
    return result


def model_record(model, record):
    """Normalize names and discard Rally-only columns absent from Arandu."""
    normalized = normalize_record(model, record or {})
    return {key: value for key, value in normalized.items() if key in model._meta.fields}


def adapt_alert(alert):
    """Build the subset accepted by the existing Arandu normalized tables."""
    current = source_for_arandu(alert["diaSource"])
    current_id = get(alert, "diaSourceId") or get(current, "diaSourceId")
    if current_id is None:
        raise ValueError("Rally packet has no diaSourceId")
    # Rally stores the object identifier on the top-level diaObject record;
    # v01-style Arandu rows expect the source's foreign-key field as well.
    object_id = get(alert.get("diaObject") or {}, "diaObjectId")
    if object_id is not None and "diaObjectId" not in current:
        current["diaObjectId"] = object_id
    current["diaSourceId"] = int(current_id)

    result = dict(alert)
    result["diaSourceId"] = int(current_id)
    result["diaSource"] = model_record(m.DiaSource, current)
    result["diaObject"] = model_record(m.DiaObject, object_for_arandu(alert.get("diaObject"))) if alert.get("diaObject") else None
    result["prvDiaSources"] = [model_record(m.DiaSource, source_for_arandu(row)) for row in alert.get("prvDiaSources") or []]
    result["prvDiaForcedSources"] = [model_record(m.DiaForcedSource, source_for_arandu(row)) for row in alert.get("prvDiaForcedSources") or []]
    result["cutoutTemplate"] = alert.get("cutoutTemplate", alert.get("cutoutReference"))
    return result


def create_raw_table():
    db.database.execute_sql(f"""
        CREATE TABLE IF NOT EXISTS {db.SCHEMA}.rally_alert (
            dia_source_id bigint PRIMARY KEY,
            dataset text NOT NULL,
            source_file text NOT NULL,
            record_index integer NOT NULL,
            schema_name text NOT NULL,
            event_mjd double precision,
            payload bytea NOT NULL,
            alert_json jsonb NOT NULL,
            ingested_at timestamptz NOT NULL DEFAULT now()
        )
    """)


def iter_packets(root, dataset, start_file, start_record):
    packet_root = Path(root) / dataset / "packet"
    files = sorted(packet_root.glob("*/1/packets/*.avro"))
    if not files:
        raise FileNotFoundError(f"no Rally packets found below {packet_root}")
    for file_index, path in enumerate(files):
        if file_index < start_file:
            continue
        with path.open("rb") as stream:
            reader = fastavro.reader(stream)
            for record_index, alert in enumerate(reader):
                if file_index == start_file and record_index < start_record:
                    continue
                yield path, record_index, alert, reader.writer_schema


def insert_raw(path, record_index, alert, schema, dataset):
    dia_id = int(alert["diaSourceId"])
    source = alert.get("diaSource") or {}
    event_mjd = get(source, "midpointMjd", "midpointMjdTai")
    db.database.execute_sql(
        f"""INSERT INTO {db.SCHEMA}.rally_alert
        (dia_source_id, dataset, source_file, record_index, schema_name,
         event_mjd, payload, alert_json)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (dia_source_id) DO NOTHING""",
        (dia_id, dataset, str(path), record_index, schema.get("name", "unknown"),
         event_mjd, native_payload(schema, alert), json.dumps(json_safe(alert))),
    )


def save_cutouts(alert, cutout_dir):
    dia_id = int(alert["diaSourceId"])
    target = Path(cutout_dir) / str(dia_id)
    names = {
        "cutoutDifference": "difference",
        "cutoutScience": "science",
        "cutoutReference": "template",
    }
    for field, name in names.items():
        data = alert.get(field)
        if data is None and field == "cutoutReference":
            data = alert.get("cutoutTemplate")
        if data:
            target.mkdir(parents=True, exist_ok=True)
            (target / f"{name}.fits").write_bytes(data)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rally-root", default=DEFAULT_RALLY_ROOT)
    parser.add_argument("--dataset", default="cosmos")
    parser.add_argument("--cutout-dir", default=db.CUTOUT_DIR)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--max-alerts", type=int, default=0)
    parser.add_argument("--start-file", type=int, default=0)
    parser.add_argument("--start-record", type=int, default=0)
    parser.add_argument("--no-cutouts", action="store_true")
    args = parser.parse_args()
    if args.batch_size <= 0 or args.max_alerts < 0:
        parser.error("--batch-size must be > 0 and --max-alerts must be >= 0")

    db.database.connect(reuse_if_open=True)
    total = 0
    try:
        m.create_all()
        create_raw_table()
        batch = []
        for path, record_index, alert, schema in iter_packets(
            args.rally_root, args.dataset, args.start_file, args.start_record
        ):
            if args.max_alerts and total + len(batch) >= args.max_alerts:
                break
            if schema.get("name") != "rapid.v00_10.alert":
                raise ValueError(f"unexpected schema {schema.get('name')!r} in {path}")
            insert_raw(path, record_index, alert, schema, args.dataset)
            adapted = adapt_alert(alert)
            if not args.no_cutouts:
                save_cutouts(alert, args.cutout_dir)
            batch.append(adapted)
            if len(batch) >= args.batch_size:
                ingest_batch(batch, not args.no_cutouts, args.cutout_dir, db.CUTOUT_BASE_URL)
                total += len(batch)
                batch = []
                print(f"loaded={total}", flush=True)
        if batch:
            ingest_batch(batch, not args.no_cutouts, args.cutout_dir, db.CUTOUT_BASE_URL)
            total += len(batch)
        print(f"done loaded={total} dataset={args.dataset}", flush=True)
    finally:
        db.database.close()


if __name__ == "__main__":
    main()


"""
python3 scripts/load_rally_database.py \
  --rally-root /home/astrodados4/downloads/RAPID_RALLY/ \
  --dataset cosmos \
  --cutout-dir /mnt/data/ncutouts \
  --batch-size 100
"""
