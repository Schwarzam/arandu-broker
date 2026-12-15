#!/usr/bin/env python3
"""
Generate synthetic RAPID v01.00 alert packets with configurable FITS cutouts
and insert them into Redis at a controlled rate.

Install:
    pip install redis fastavro astropy numpy

Run:
    python3 -m arandu.producer --rate 20
    python3 -m arandu.producer --rate 1 --stream rapid:alerts
    python3 -m arandu.producer --rate 50 --max-alerts 10000
    python3 -m arandu.producer --rate 5                  # auto-resume diaSourceId
"""

import argparse
import io
import json
import math
import multiprocessing
import os
import random
import secrets
import re
import signal
import time
from datetime import datetime, timezone
from pathlib import Path

import fastavro
import numpy as np
import redis
from astropy.io import fits

from arandu import db


SCHEMA_DIR = "alerts_newschema/schema/01/00"

SCHEMA_FILES = [
    "rapid.v01_00.diaSource.avsc",
    "rapid.v01_00.diaForcedSource.avsc",
    "rapid.v01_00.diaObject.avsc",
    "rapid.v01_00.ssSource.avsc",
    "rapid.v01_00.mpc_orbits.avsc",
    "rapid.v01_00.alert.avsc",
]

ROMAN_FILTERS = ["F062", "F087", "F106", "F129", "F146", "F158", "F184", "F213"]

STOP = False
DEFAULT_START_ID = 9503000001
DEFAULT_ROMAN_IMAGES = "/home/astrodados4/downloads/roman_truth/roman/preview/RomanTDS/images/simple_model"
DEFAULT_ROMAN_TRUTH = "/home/astrodados4/downloads/roman_truth/roman/preview/RomanTDS/truth"
DEFAULT_ID_COUNTER_KEY = "rapid:producer:next_dia_source_id"
DEFAULT_ROMAN_OBJECT_MAP_KEY = "rapid:producer:roman_object_ids"
DEFAULT_RALLY_ROOT = "/home/astrodados4/downloads/RAPID_RALLY"
DEFAULT_RALLY_SCHEMA_KEY = "rapid:schema:v00_10"


def handle_stop(signum, frame):
    global STOP
    STOP = True


signal.signal(signal.SIGINT, handle_stop)
signal.signal(signal.SIGTERM, handle_stop)


def _field_get(fields, key):
    if key in fields:
        return fields[key]
    return fields.get(key.encode("utf-8"))


def database_last_dia_source_id():
    """Return the latest committed alert ID, or None when Postgres is unavailable."""
    was_closed = db.database.is_closed()
    try:
        db.database.connect(reuse_if_open=True)
        cursor = db.database.execute_sql(
            f'SELECT MAX(dia_source_id) FROM "{db.SCHEMA}"."alert"'
        )
        value = cursor.fetchone()[0]
        return int(value) if value is not None else None
    except Exception:  # The standalone producer may be intentionally DB-free.
        return None
    finally:
        if was_closed and not db.database.is_closed():
            db.database.close()


def resolve_start_id(client, stream, requested_start_id):
    """Pick the first diaSourceId for this run.

    Explicit --start-id wins. Otherwise, resume after the highest ID in either
    the Redis work queue or committed Postgres alerts. Redis entries are
    deleted after processing, so it cannot be the sole resume source.
    """
    if requested_start_id is not None:
        return requested_start_id, "cli"

    candidates = []
    latest = client.xrevrange(stream, count=1)
    if latest:
        _msg_id, fields = latest[0]
        raw_dia_source_id = _field_get(fields, "diaSourceId")
        if raw_dia_source_id is not None:
            candidates.append((int(raw_dia_source_id), "stream"))

    database_id = database_last_dia_source_id()
    if database_id is not None:
        candidates.append((database_id, "database"))

    if candidates:
        latest_id, source = max(candidates)
        return latest_id + 1, source

    return DEFAULT_START_ID, "default"


def initialize_id_counter(client, key, first_id):
    """Initialize the durable ID allocator without moving it backwards."""
    requested_previous = int(first_id) - 1
    current = client.get(key)
    if current is None:
        client.set(key, requested_previous, nx=True)
        current = client.get(key)
    if current is not None and int(current) < requested_previous:
        # This path is only reached when a stream/DB was restored without its
        # producer key.  Never lower an existing counter: that would duplicate
        # IDs from a still-running producer.
        client.set(key, requested_previous)


def allocate_roman_object_id(client, mapping_key, claimed_key, truth_object_id):
    """Return a random, collision-safe DiaObject ID for a truth object."""
    truth_object_id = str(int(truth_object_id))
    existing = client.hget(mapping_key, truth_object_id)
    if existing is not None:
        return int(existing)

    while True:
        # Keep IDs positive and within PostgreSQL BIGINT's signed range.
        candidate = secrets.randbits(62) + 1
        if client.sadd(claimed_key, candidate) != 1:
            continue
        if client.hsetnx(mapping_key, truth_object_id, candidate):
            return candidate
        existing = client.hget(mapping_key, truth_object_id)
        if existing is not None:
            return int(existing)


def _roman_truth_path(image_path, image_root, truth_root):
    relative = os.path.relpath(image_path, image_root)
    relative = re.sub(r"^([^/]+)/", r"\1/", relative)
    relative = re.sub(r"Roman_TDS_simple_model_", "Roman_TDS_index_", relative)
    if relative.endswith(".fits.gz"):
        relative = relative[:-8] + ".txt"
    return os.path.join(truth_root, relative)


def _read_truth_rows(path):
    with open(path, encoding="utf-8") as truth:
        for line in truth:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            fields = line.split()
            if len(fields) < 9:
                continue
            yield {
                "object_id": int(fields[0]),
                "ra": float(fields[1]),
                "dec": float(fields[2]),
                "x": float(fields[3]),
                "y": float(fields[4]),
                "realized_flux": float(fields[5]),
                "flux": float(fields[6]),
                "mag": float(fields[7]),
                "obj_type": fields[8],
            }


def iter_roman_sources(image_root, truth_root, max_sources_per_image=0, start_position=0):
    """Yield real RomanTDS images and their matching truth detections."""
    paths = sorted(os.path.join(root, name)
                   for root, _dirs, names in os.walk(image_root)
                   for name in names if name.endswith(".fits.gz"))
    if not paths:
        raise FileNotFoundError(f"no Roman FITS images found below {image_root}")
    position = 0
    for image_path in paths:
        truth_path = _roman_truth_path(image_path, image_root, truth_root)
        if not os.path.exists(truth_path):
            continue
        with fits.open(image_path, memmap=False) as hdul:
            header = hdul[0].header.copy()
            sci_hdu = hdul["SCI"]
            height = int(sci_hdu.header.get("NAXIS2", 0))
            width = int(sci_hdu.header.get("NAXIS1", 0))
            data = None
            rows = _read_truth_rows(truth_path)
            selected = 0
            for row in rows:
                # The truth catalog is a detector tile plus a small margin;
                # sources outside the SCI footprint cannot produce a cutout.
                if not (0 <= row["x"] <= width and 0 <= row["y"] <= height):
                    continue
                if max_sources_per_image and selected >= max_sources_per_image:
                    break
                selected += 1
                if position < start_position:
                    position += 1
                    continue
                if data is None:
                    data = np.asarray(sci_hdu.data)
                if position >= start_position:
                    yield position, image_path, header, data, row
                position += 1


def _roman_cutout(data, header, row, source, kind, size=128):
    """Serialize a real SCI cutout centered on one truth detection."""
    height, width = data.shape[-2:]
    cx = max(0, min(width - 1, int(round(row["x"])) - 1))
    cy = max(0, min(height - 1, int(round(row["y"])) - 1))
    half = size // 2
    x0, x1 = max(0, cx - half), min(width, cx + half)
    y0, y1 = max(0, cy - half), min(height, cy + half)
    cutout = np.asarray(data[y0:y1, x0:x1], dtype=np.float32)
    hdu = fits.PrimaryHDU(cutout, header=header)
    hdu.header["CUTTYPE"] = (kind, "RomanTDS SCI cutout")
    hdu.header["MJD-OBS"] = (source["midpointMjdTai"], "Observation MJD")
    hdu.header["FIELD"] = (source["field"], "Roman pointing field")
    hdu.header["OBJECT"] = (int(row["object_id"]), "Roman truth object")
    hdu.header["XTRUTH"] = (row["x"], "Truth detector X")
    hdu.header["YTRUTH"] = (row["y"], "Truth detector Y")
    buf = io.BytesIO()
    hdu.writeto(buf)
    return buf.getvalue()


def make_roman_alert(
    alert_id, image_path, header, data, row, cutout_size=128,
    include_cutouts=True, previous_sources=None, coordinates=None,
    dia_object_id=None,
):
    field_match = re.search(r"/([0-9]+)/Roman_TDS_", image_path)
    field = int(field_match.group(1)) if field_match else 0
    sca = int(header.get("SCA_NUM", 0))
    flux = max(0.0, float(row["realized_flux"]))
    ra, dec = coordinates or (float(row["ra"]), float(row["dec"]))
    dia_object_id = int(row["object_id"] if dia_object_id is None else dia_object_id)
    source = make_dia_source(
        alert_id, object_id=dia_object_id, mjd=float(header["MJD-OBS"]),
        ra=ra, dec=dec,
        band=str(header.get("FILTER", "UNKNOWN")), flux=flux,
    )
    source.update({
        "visit": field,
        "detector": sca,
        "x": float(row["x"]),
        "y": float(row["y"]),
        "field": field,
        "sca": sca,
        "expid": field,
        "pid": field,
        "scienceFlux": flux,
        "scienceFluxErr": float(max(1.0, math.sqrt(flux))),
        "templateFlux": None,
        "templateFluxErr": None,
        "apFlux": flux,
        "apFluxErr": float(max(1.0, math.sqrt(flux))),
    })
    image_cutout = (
        _roman_cutout(data, header, row, source, "SCIENCE", cutout_size)
        if include_cutouts else None
    )
    previous_sources = list(previous_sources or [])
    return {
        "diaSourceId": int(alert_id),
        "observation_reason": "RomanTDS simulated detection",
        "target_name": str(dia_object_id),
        "diaSource": source,
        "prvDiaSources": previous_sources or None,
        "prvDiaForcedSources": None,
        "diaObject": make_dia_object(
            dia_object_id, source["ra"], source["dec"], previous_sources + [source]
        ),
        "ssSource": None,
        "mpc_orbits": None,
        "cutoutDifference": image_cutout,
        "cutoutScience": image_cutout,
        "cutoutTemplate": None,
    }


def nullable(t):
    return ["null", t]


def write_schema(path, schema):
    with open(path, "w") as f:
        json.dump(schema, f, indent=2)


def create_schema_files():
    os.makedirs(SCHEMA_DIR, exist_ok=True)

    ns = "rapid.v01_00"

    dia_source = {
        "version": "01.00",
        "type": "record",
        "namespace": ns,
        "name": "diaSource",
        "doc": "RAPID alert schema: individual source detection on a difference image",
        "fields": [
            {"name": "diaSourceId", "type": "long"},
            {"name": "visit", "type": "long"},
            {"name": "detector", "type": "int"},
            {"name": "diaObjectId", "type": nullable("long"), "default": None},
            {"name": "ssObjectId", "type": nullable("long"), "default": None},
            {"name": "parentDiaSourceId", "type": nullable("long"), "default": None},
            {"name": "midpointMjdTai", "type": "double"},
            {"name": "ra", "type": "double"},
            {"name": "dec", "type": "double"},
            {"name": "raErr", "type": nullable("float"), "default": None},
            {"name": "decErr", "type": nullable("float"), "default": None},
            {"name": "x", "type": "float"},
            {"name": "y", "type": "float"},
            {"name": "xErr", "type": nullable("float"), "default": None},
            {"name": "yErr", "type": nullable("float"), "default": None},
            {"name": "band", "type": nullable("string"), "default": None},
            {"name": "psfFlux", "type": nullable("float"), "default": None},
            {"name": "psfFluxErr", "type": nullable("float"), "default": None},
            {"name": "snr", "type": nullable("float"), "default": None},
            {"name": "extendedness", "type": nullable("float"), "default": None},
            {"name": "reliability", "type": nullable("float"), "default": None},
            {"name": "flags", "type": "long"},
            {"name": "apFlux", "type": nullable("float"), "default": None},
            {"name": "apFluxErr", "type": nullable("float"), "default": None},
            {"name": "trailFlux", "type": nullable("float"), "default": None},
            {"name": "trailFluxErr", "type": nullable("float"), "default": None},
            {"name": "trailLength", "type": nullable("float"), "default": None},
            {"name": "trailAngle", "type": nullable("float"), "default": None},
            {"name": "scienceFlux", "type": nullable("float"), "default": None},
            {"name": "scienceFluxErr", "type": nullable("float"), "default": None},
            {"name": "templateFlux", "type": nullable("float"), "default": None},
            {"name": "templateFluxErr", "type": nullable("float"), "default": None},
            {"name": "dipoleMeanFlux", "type": nullable("float"), "default": None},
            {"name": "dipoleFluxErr", "type": nullable("float"), "default": None},
            {"name": "dipoleLength", "type": nullable("float"), "default": None},
            {"name": "dipoleAngle", "type": nullable("float"), "default": None},
            {"name": "ixx", "type": nullable("float"), "default": None},
            {"name": "iyy", "type": nullable("float"), "default": None},
            {"name": "ixy", "type": nullable("float"), "default": None},
            {"name": "ixxErr", "type": nullable("float"), "default": None},
            {"name": "iyyErr", "type": nullable("float"), "default": None},
            {"name": "ixyErr", "type": nullable("float"), "default": None},
            {"name": "pixelFlags_saturated", "type": nullable("boolean"), "default": None},
            {"name": "pixelFlags_bad", "type": nullable("boolean"), "default": None},
            {"name": "pixelFlags_edge", "type": nullable("boolean"), "default": None},
            {"name": "pixelFlags_cr", "type": nullable("boolean"), "default": None},
            {"name": "timeProcessedMjdTai", "type": nullable("double"), "default": None},
            {"name": "timeWithdrawnMjdTai", "type": nullable("double"), "default": None},
            {"name": "sca", "type": "int"},
            {"name": "field", "type": "int"},
            {"name": "hp6", "type": "int"},
            {"name": "hp9", "type": "int"},
            {"name": "pid", "type": "long"},
            {"name": "expid", "type": "int"},
            {"name": "isdiffpos", "type": "boolean"},
            {"name": "qfit", "type": nullable("float"), "default": None},
            {"name": "cfit", "type": nullable("float"), "default": None},
            {"name": "redchi", "type": nullable("float"), "default": None},
            {"name": "npixfit", "type": nullable("int"), "default": None},
            {"name": "sharpness", "type": nullable("float"), "default": None},
            {"name": "roundness1", "type": nullable("float"), "default": None},
            {"name": "roundness2", "type": nullable("float"), "default": None},
            {"name": "peak", "type": nullable("float"), "default": None},
        ],
    }

    dia_forced_source = {
        "version": "01.00",
        "type": "record",
        "namespace": ns,
        "name": "diaForcedSource",
        "doc": "RAPID alert schema: forced photometry measurement at a diaObject position",
        "fields": [
            {"name": "diaForcedSourceId", "type": "long"},
            {"name": "diaObjectId", "type": "long"},
            {"name": "visit", "type": "long"},
            {"name": "detector", "type": "int"},
            {"name": "ra", "type": "double"},
            {"name": "dec", "type": "double"},
            {"name": "band", "type": nullable("string"), "default": None},
            {"name": "psfFlux", "type": nullable("float"), "default": None},
            {"name": "psfFluxErr", "type": nullable("float"), "default": None},
            {"name": "scienceFlux", "type": nullable("float"), "default": None},
            {"name": "scienceFluxErr", "type": nullable("float"), "default": None},
            {"name": "midpointMjdTai", "type": "double"},
            {"name": "timeProcessedMjdTai", "type": "double"},
            {"name": "timeWithdrawnMjdTai", "type": nullable("double"), "default": None},
        ],
    }

    dia_object_fields = [
        {"name": "diaObjectId", "type": "long"},
        {"name": "ra", "type": "double"},
        {"name": "dec", "type": "double"},
        {"name": "raErr", "type": nullable("float"), "default": None},
        {"name": "decErr", "type": nullable("float"), "default": None},
        {"name": "nDiaSources", "type": "int"},
        {"name": "firstDiaSourceMjdTai", "type": nullable("double"), "default": None},
        {"name": "lastDiaSourceMjdTai", "type": nullable("double"), "default": None},
        {"name": "validityStartMjdTai", "type": "double"},
    ]

    for band in ROMAN_FILTERS:
        dia_object_fields.extend(
            [
                {"name": f"{band}PsfFluxMean", "type": nullable("float"), "default": None},
                {"name": f"{band}PsfFluxSigma", "type": nullable("float"), "default": None},
                {"name": f"{band}PsfFluxNdata", "type": nullable("int"), "default": None},
                {"name": f"{band}PsfFluxMin", "type": nullable("float"), "default": None},
                {"name": f"{band}PsfFluxMax", "type": nullable("float"), "default": None},
            ]
        )

    dia_object = {
        "version": "01.00",
        "type": "record",
        "namespace": ns,
        "name": "diaObject",
        "doc": "RAPID alert schema: astronomical object derived from DIASources",
        "fields": dia_object_fields,
    }

    ss_source = {
        "version": "01.00",
        "type": "record",
        "namespace": ns,
        "name": "ssSource",
        "doc": "RAPID alert schema: solar system source association",
        "fields": [
            {"name": "ssSourceId", "type": "long"},
            {"name": "diaSourceId", "type": "long"},
            {"name": "ssObjectId", "type": nullable("long"), "default": None},
            {"name": "heliocentricX", "type": nullable("double"), "default": None},
            {"name": "heliocentricY", "type": nullable("double"), "default": None},
            {"name": "heliocentricZ", "type": nullable("double"), "default": None},
            {"name": "phaseAngle", "type": nullable("float"), "default": None},
            {"name": "heliocentricDist", "type": nullable("float"), "default": None},
            {"name": "topocentricDist", "type": nullable("float"), "default": None},
        ],
    }

    mpc_orbits = {
        "version": "01.00",
        "type": "record",
        "namespace": ns,
        "name": "mpc_orbits",
        "doc": "RAPID alert schema: MPC orbital elements",
        "fields": [
            {"name": "id", "type": "string"},
            {"name": "a", "type": nullable("double"), "default": None},
            {"name": "e", "type": nullable("double"), "default": None},
            {"name": "incl", "type": nullable("double"), "default": None},
            {"name": "Omega", "type": nullable("double"), "default": None},
            {"name": "omega", "type": nullable("double"), "default": None},
            {"name": "M", "type": nullable("double"), "default": None},
            {"name": "epoch", "type": nullable("double"), "default": None},
            {"name": "H", "type": nullable("float"), "default": None},
            {"name": "G", "type": nullable("float"), "default": None},
        ],
    }

    alert = {
        "version": "01.00",
        "type": "record",
        "namespace": ns,
        "name": "alert",
        "doc": "RAPID alert schema: top-level alert record (LSST-compatible)",
        "fields": [
            {"name": "diaSourceId", "type": "long"},
            {"name": "observation_reason", "type": nullable("string"), "default": None},
            {"name": "target_name", "type": nullable("string"), "default": None},
            {"name": "diaSource", "type": f"{ns}.diaSource"},
            {
                "name": "prvDiaSources",
                "type": ["null", {"type": "array", "items": f"{ns}.diaSource"}],
                "default": None,
            },
            {
                "name": "prvDiaForcedSources",
                "type": ["null", {"type": "array", "items": f"{ns}.diaForcedSource"}],
                "default": None,
            },
            {"name": "diaObject", "type": ["null", f"{ns}.diaObject"], "default": None},
            {"name": "ssSource", "type": ["null", f"{ns}.ssSource"], "default": None},
            {"name": "mpc_orbits", "type": ["null", f"{ns}.mpc_orbits"], "default": None},
            {"name": "cutoutDifference", "type": nullable("bytes"), "default": None},
            {"name": "cutoutScience", "type": nullable("bytes"), "default": None},
            {"name": "cutoutTemplate", "type": nullable("bytes"), "default": None},
        ],
    }

    write_schema(os.path.join(SCHEMA_DIR, "rapid.v01_00.diaSource.avsc"), dia_source)
    write_schema(os.path.join(SCHEMA_DIR, "rapid.v01_00.diaForcedSource.avsc"), dia_forced_source)
    write_schema(os.path.join(SCHEMA_DIR, "rapid.v01_00.diaObject.avsc"), dia_object)
    write_schema(os.path.join(SCHEMA_DIR, "rapid.v01_00.ssSource.avsc"), ss_source)
    write_schema(os.path.join(SCHEMA_DIR, "rapid.v01_00.mpc_orbits.avsc"), mpc_orbits)
    write_schema(os.path.join(SCHEMA_DIR, "rapid.v01_00.alert.avsc"), alert)


def load_schema():
    create_schema_files()
    paths = [os.path.join(SCHEMA_DIR, name) for name in SCHEMA_FILES]
    return fastavro.schema.load_schema_ordered(paths)


def iter_rally_alerts(root, dataset, start_file=0, start_record=0):
    """Yield native Rally alert records in deterministic archive order.

    Each yielded item is ``(relative_path, record_index, record, schema)``.
    The archive's Avro writer schema is returned so callers can preserve the
    exact ``rapid.v00_10.alert`` contract instead of translating the record.
    """
    dataset_root = Path(root) / dataset / "packet"
    files = sorted(dataset_root.glob("*/1/packets/*.avro"))
    if not files:
        raise FileNotFoundError(f"no Rally alert files found below {dataset_root}")
    for file_index, path in enumerate(files):
        if file_index < start_file:
            continue
        with path.open("rb") as stream:
            avro = fastavro.reader(stream)
            schema = avro.writer_schema
            for record_index, record in enumerate(avro):
                if file_index == start_file and record_index < start_record:
                    continue
                yield str(path.relative_to(root)), record_index, record, schema


def encode_with_schema(schema, alert):
    """Encode one alert using the schema embedded in its Rally Avro file."""
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, schema, alert)
    return buf.getvalue()


def produce_rally_stream(args):
    """Replay native Rally Avro alerts to a Redis stream.

    A run is finite unless ``--loop`` is supplied. The cursor is written only
    after the XADD pipeline succeeds, allowing a later ``--resume`` run to
    continue after the last committed record.
    """
    r = redis.Redis(
        host=args.redis_host,
        port=args.redis_port,
        db=args.redis_db,
        decode_responses=False,
    )
    r.ping()
    cursor = {"file": "", "record": 0}
    if args.rally_resume:
        raw_cursor = r.get(args.rally_cursor_key)
        if raw_cursor:
            cursor = json.loads(raw_cursor)

    total = 0
    loop_number = 0
    next_time = time.perf_counter()
    expected_schema = None
    while not STOP:
        start_file = 0
        start_record = 0
        if cursor["file"]:
            files = sorted(
                (Path(args.rally_root) / args.rally_dataset / "packet").glob(
                    "*/1/packets/*.avro"
                )
            )
            relative_files = [str(path.relative_to(args.rally_root)) for path in files]
            if cursor["file"] in relative_files:
                start_file = relative_files.index(cursor["file"])
                start_record = int(cursor["record"])

        emitted_this_loop = 0
        for relative_path, record_index, alert, schema in iter_rally_alerts(
            args.rally_root,
            args.rally_dataset,
            start_file=start_file,
            start_record=start_record,
        ):
            if STOP or (args.max_alerts and total >= args.max_alerts):
                break
            schema_name = schema.get("name")
            if expected_schema is None:
                expected_schema = schema
                if schema_name != "rapid.v00_10.alert":
                    raise ValueError(
                        f"unexpected Rally schema {schema_name!r}; expected rapid.v00_10.alert"
                    )
                r.set(args.rally_schema_key, json.dumps(schema).encode("utf-8"))
            elif schema != expected_schema:
                raise ValueError(f"schema changed while reading {relative_path}")

            payload = encode_with_schema(schema, alert)
            created_utc = datetime.now(timezone.utc).isoformat().encode("utf-8")
            r.xadd(
                args.stream,
                {
                    b"schema": b"rapid.v00_10.alert",
                    b"schema_key": args.rally_schema_key.encode("utf-8"),
                    b"diaSourceId": str(alert["diaSourceId"]).encode("utf-8"),
                    b"created_utc": created_utc,
                    b"rally_file": relative_path.encode("utf-8"),
                    b"rally_record": str(record_index).encode("utf-8"),
                    b"payload": payload,
                },
                maxlen=None,
            )
            cursor = {"file": relative_path, "record": record_index + 1}
            r.set(args.rally_cursor_key, json.dumps(cursor).encode("utf-8"))
            total += 1
            emitted_this_loop += 1
            if total % max(1, int(args.rate)) == 0:
                print(
                    f"sent={total} loop={loop_number} dataset={args.rally_dataset} "
                    f"diaSourceId={alert['diaSourceId']} file={relative_path} record={record_index}",
                    flush=True,
                )
            next_time += 1.0 / args.rate
            sleep_time = next_time - time.perf_counter()
            if sleep_time > 0:
                time.sleep(sleep_time)
            else:
                next_time = time.perf_counter()

        if args.max_alerts and total >= args.max_alerts:
            break
        if STOP or not args.rally_loop:
            break
        if emitted_this_loop == 0:
            raise RuntimeError("Rally archive loop made no progress")
        loop_number += 1
        cursor = {"file": "", "record": 0}
        r.set(args.rally_cursor_key, json.dumps(cursor).encode("utf-8"))
        print(f"rally archive complete; starting loop={loop_number}", flush=True)

    print(f"done sent={total} loops={loop_number + 1}", flush=True)


def _fits_bytes(data, source, kind):
    """Serialize a synthetic cutout with enough metadata to be inspectable."""
    hdu = fits.PrimaryHDU(np.asarray(data, dtype=np.float32))
    header = hdu.header
    header["CUTTYPE"] = (kind, "Synthetic cutout type")
    header["MJD-OBS"] = (source["midpointMjdTai"], "Observation MJD (TAI)")
    header["FILTER"] = (source["band"], "Roman filter")
    header["DIFFFLX"] = (source["psfFlux"], "Injected difference flux")
    header["CRPIX1"] = (data.shape[1] / 2 + 0.5, "Reference pixel")
    header["CRPIX2"] = (data.shape[0] / 2 + 0.5, "Reference pixel")
    header["CRVAL1"] = (source["ra"], "Reference RA [deg]")
    header["CRVAL2"] = (source["dec"], "Reference Dec [deg]")
    header["CTYPE1"] = "RA---TAN"
    header["CTYPE2"] = "DEC--TAN"
    header["CDELT1"] = -0.0000305556  # 0.11 arcsec/pixel
    header["CDELT2"] = 0.0000305556
    buf = io.BytesIO()
    hdu.writeto(buf)
    return buf.getvalue()


def make_fits_cutouts(source, size=128):
    """Make mutually consistent template, science, and difference FITS images.

    The template contains a persistent source and a faint host.  The science
    image adds the transient difference flux, and the difference image is
    exactly ``science - template``.  All three use the same WCS and source
    pixel location.
    """
    yy, xx = np.mgrid[0:size, 0:size]
    cx = size / 2 + random.uniform(-4.0, 4.0)
    cy = size / 2 + random.uniform(-4.0, 4.0)
    sigma = random.uniform(1.3, 2.2)
    psf = np.exp(-((xx - cx) ** 2 + (yy - cy) ** 2) / (2.0 * sigma**2))
    psf /= psf.sum()

    # Values in the catalog are fluxes; these image amplitudes use the same
    # relative scale while remaining pleasant to display in a FITS viewer.
    template_flux = max(300.0, float(source["psfFlux"]) * random.uniform(0.4, 1.2))
    difference_flux = float(source["psfFlux"])
    host = 120.0 * np.exp(-((xx - cx) ** 2 + (yy - cy) ** 2) / (2.0 * 7.0**2))
    template = 1_000.0 + host + template_flux * psf
    difference = difference_flux * psf + np.random.normal(0.0, 3.0, (size, size))
    science = template + difference

    source["templateFlux"] = float(template_flux)
    source["scienceFlux"] = float(template_flux + difference_flux)
    source["templateFluxErr"] = float(max(1.0, math.sqrt(template_flux)))
    source["scienceFluxErr"] = float(max(1.0, math.sqrt(template_flux + difference_flux)))
    return (
        _fits_bytes(difference, source, "DIFFERENCE"),
        _fits_bytes(science, source, "SCIENCE"),
        _fits_bytes(template, source, "TEMPLATE"),
    )


def mjd_now():
    unix = time.time()
    return unix / 86400.0 + 40587.0


def make_dia_source(
    alert_id,
    object_id=None,
    *,
    mjd=None,
    ra=None,
    dec=None,
    band=None,
    flux=None,
):
    band = band or random.choice(ROMAN_FILTERS)
    flux = float(flux if flux is not None else 10 ** random.uniform(2.0, 4.2))
    flux_err = max(3.0, math.sqrt(abs(flux)) * random.uniform(0.8, 1.3))
    snr = flux / flux_err
    ra = random.uniform(0.0, 360.0) if ra is None else ra
    dec = random.uniform(-60.0, 20.0) if dec is None else dec
    sca = random.randint(1, 18)
    expid = alert_id // 1_000_000

    return {
        "diaSourceId": int(alert_id),
        "visit": int(expid),
        "detector": int(sca),
        "diaObjectId": object_id,
        "ssObjectId": None,
        "parentDiaSourceId": None,
        "midpointMjdTai": float(mjd_now() if mjd is None else mjd),
        "ra": float(ra),
        "dec": float(dec),
        "raErr": random.uniform(1e-7, 5e-6),
        "decErr": random.uniform(1e-7, 5e-6),
        "x": random.uniform(100.0, 3900.0),
        "y": random.uniform(100.0, 3900.0),
        "xErr": None,
        "yErr": None,
        "band": band,
        "psfFlux": float(flux),
        "psfFluxErr": float(flux_err),
        "snr": float(snr),
        "extendedness": random.random(),
        "reliability": None,
        "flags": 0,
        "apFlux": float(flux * random.uniform(0.8, 1.2)),
        "apFluxErr": None,
        "trailFlux": None,
        "trailFluxErr": None,
        "trailLength": None,
        "trailAngle": None,
        "scienceFlux": None,
        "scienceFluxErr": None,
        "templateFlux": None,
        "templateFluxErr": None,
        "dipoleMeanFlux": None,
        "dipoleFluxErr": None,
        "dipoleLength": None,
        "dipoleAngle": None,
        "ixx": random.uniform(0.005, 0.15),
        "iyy": random.uniform(0.005, 0.15),
        "ixy": random.uniform(-0.02, 0.02),
        "ixxErr": random.uniform(1e-6, 1e-4),
        "iyyErr": random.uniform(1e-6, 1e-4),
        "ixyErr": random.uniform(1e-7, 1e-5),
        "pixelFlags_saturated": False,
        "pixelFlags_bad": False,
        "pixelFlags_edge": False,
        "pixelFlags_cr": None,
        "timeProcessedMjdTai": None,
        "timeWithdrawnMjdTai": None,
        "sca": int(sca),
        "field": random.randint(1, 9_000_000),
        "hp6": random.randint(0, 12 * 64 * 64 - 1),
        "hp9": random.randint(0, 12 * 512 * 512 - 1),
        "pid": 0,
        "expid": int(expid),
        "isdiffpos": True,
        "qfit": random.uniform(0.0, 3.0),
        "cfit": random.uniform(0.0, 0.1),
        "redchi": random.uniform(0.5, 3.0),
        "npixfit": random.randint(50, 400),
        "sharpness": random.uniform(0.2, 1.2),
        "roundness1": random.uniform(-1.0, 1.0),
        "roundness2": random.uniform(-1.0, 1.0),
        "peak": random.uniform(0.1, 100.0),
    }


def make_dia_object(object_id, ra, dec, sources):
    """Summarize the generated light curve in the DiaObject band fields."""
    current_mjd = max(row["midpointMjdTai"] for row in sources)
    obj = {
        "diaObjectId": int(object_id),
        "ra": float(ra),
        "dec": float(dec),
        "raErr": None,
        "decErr": None,
        "nDiaSources": len(sources),
        "firstDiaSourceMjdTai": min(row["midpointMjdTai"] for row in sources),
        "lastDiaSourceMjdTai": current_mjd,
        "validityStartMjdTai": current_mjd,
    }

    for band in ROMAN_FILTERS:
        fluxes = [row["psfFlux"] for row in sources if row["band"] == band]
        if not fluxes:
            obj[f"{band}PsfFluxMean"] = None
            obj[f"{band}PsfFluxSigma"] = None
            obj[f"{band}PsfFluxNdata"] = None
            obj[f"{band}PsfFluxMin"] = None
            obj[f"{band}PsfFluxMax"] = None
        else:
            n = len(fluxes)
            mean = float(np.mean(fluxes))
            sigma = float(np.std(fluxes))
            obj[f"{band}PsfFluxMean"] = float(mean)
            obj[f"{band}PsfFluxSigma"] = float(sigma)
            obj[f"{band}PsfFluxNdata"] = int(n)
            obj[f"{band}PsfFluxMin"] = float(min(fluxes))
            obj[f"{band}PsfFluxMax"] = float(max(fluxes))

    return obj


def _lightcurve_flux(mjd, profile, band):
    """Positive transient-like flux: baseline plus a Gaussian outburst."""
    band_scale = profile["band_scales"][band]
    phase = (mjd - profile["peak_mjd"]) / profile["width_days"]
    return band_scale * (profile["baseline"] + profile["amplitude"] * math.exp(-0.5 * phase**2))


def _lightcurve_profile(current_mjd):
    return {
        "baseline": 10 ** random.uniform(1.7, 2.7),
        "amplitude": 10 ** random.uniform(3.0, 4.3),
        "peak_mjd": current_mjd - random.uniform(-3.0, 35.0),
        "width_days": random.uniform(4.0, 20.0),
        "band_scales": {band: random.uniform(0.75, 1.25) for band in ROMAN_FILTERS},
    }


def make_alert(
    alert_id,
    include_history=True,
    include_object=True,
    include_cutouts=True,
    cutout_size=128,
    observation_mjd=None,
    object_id_base=None,
    existing_object_id_base=None,
    existing_object_count=None,
):
    if include_object:
        if existing_object_id_base is not None:
            offset = int(alert_id)
            if existing_object_count is not None:
                offset %= existing_object_count
            object_id = existing_object_id_base + offset
        elif object_id_base is not None:
            object_id = object_id_base + int(alert_id)
        else:
            object_id = random.randint(10_000_000, 99_999_999)
    else:
        object_id = None
    current_mjd = mjd_now() if observation_mjd is None else float(observation_mjd)
    profile = _lightcurve_profile(current_mjd)
    ra = random.uniform(0.0, 360.0)
    dec = random.uniform(-60.0, 20.0)
    band = random.choice(ROMAN_FILTERS)
    dia_source = make_dia_source(
        alert_id, object_id=object_id, mjd=current_mjd, ra=ra, dec=dec, band=band,
        flux=_lightcurve_flux(current_mjd, profile, band),
    )

    prv_sources = None
    if include_history and object_id is not None:
        n_prev = random.randint(6, 30)
        previous_mjds = sorted(current_mjd - random.uniform(0.25, 120.0) for _ in range(n_prev))
        prv_sources = []
        for i, previous_mjd in enumerate(previous_mjds):
            prev_id = object_id * 1_000 + i
            previous_band = random.choice(ROMAN_FILTERS)
            prev = make_dia_source(
                prev_id,
                object_id=object_id,
                mjd=previous_mjd,
                ra=ra + random.uniform(-1e-5, 1e-5),
                dec=dec + random.uniform(-1e-5, 1e-5),
                band=previous_band,
                flux=_lightcurve_flux(previous_mjd, profile, previous_band),
            )
            prv_sources.append(prev)
        if not prv_sources:
            prv_sources = None

    dia_object = None
    if include_object and object_id is not None:
        dia_object = make_dia_object(
            object_id=object_id,
            ra=dia_source["ra"],
            dec=dia_source["dec"],
            sources=(prv_sources or []) + [dia_source],
        )

    if include_cutouts:
        cutout_difference, cutout_science, cutout_template = make_fits_cutouts(
            dia_source, cutout_size
        )
    else:
        cutout_difference = None
        cutout_science = None
        cutout_template = None

    return {
        "diaSourceId": int(alert_id),
        "observation_reason": None,
        "target_name": None,
        "diaSource": dia_source,
        "prvDiaSources": prv_sources,
        "prvDiaForcedSources": None,
        "diaObject": dia_object,
        "ssSource": None,
        "mpc_orbits": None,
        "cutoutDifference": cutout_difference,
        "cutoutScience": cutout_science,
        "cutoutTemplate": cutout_template,
    }


def encode_avro(schema, alert):
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, schema, alert)
    return buf.getvalue()


def produce_stream(args, schema, alert_id, max_alerts, rate, worker_index=0):
    """Emit one producer shard.

    A shard owns a disjoint contiguous ID range.  Sharding is intentionally a
    producer-side benchmark feature: one Python process must not be mistaken
    for the maximum rate of Redis or the downstream pipeline.
    """
    r = redis.Redis(
        host=args.redis_host,
        port=args.redis_port,
        db=args.redis_db,
        decode_responses=False,
    )
    r.ping()
    r.set(args.schema_key, json.dumps(schema).encode("utf-8"))

    roman_sources = None
    roman_position = 0
    roman_cycle = 0
    roman_history = {}
    roman_coordinates = {}
    if args.source == "roman":
        roman_position = int(r.get(args.roman_cursor_key) or 0)
        if roman_position == 0:
            r.delete(args.roman_object_map_key, args.roman_object_claims_key)
        roman_sources = iter_roman_sources(
            args.roman_images, args.roman_truth, args.roman_max_sources_per_image,
            roman_position,
        )

    interval = 1.0 / rate
    next_time = time.perf_counter()
    count = 0
    while not STOP:
        if max_alerts and count >= max_alerts:
            break

        pending = []
        pending_positions = []
        while len(pending) < args.xadd_batch:
            if max_alerts and count + len(pending) >= max_alerts:
                break
            current_id = r.incr(args.id_counter_key)
            if args.source == "roman":
                item = next(roman_sources, None)
                if item is None:
                    # Replay the dataset after its final detection. IDs remain
                    # unique because they come from the durable Redis counter.
                    roman_cycle += 1
                    roman_history.clear()
                    roman_coordinates.clear()
                    r.delete(args.roman_object_map_key, args.roman_object_claims_key)
                    roman_position = 0
                    r.set(args.roman_cursor_key, 0)
                    roman_sources = iter_roman_sources(
                        args.roman_images, args.roman_truth, args.roman_max_sources_per_image
                    )
                    item = next(roman_sources)
                _position, image_path, header, data, row = item
                pending_positions.append(_position)
                object_id = int(row["object_id"])
                dia_object_id = allocate_roman_object_id(
                    r, args.roman_object_map_key, args.roman_object_claims_key, object_id
                )
                coordinates = roman_coordinates.setdefault(
                    object_id,
                    (random.uniform(0.0, 360.0), random.uniform(-60.0, 20.0)),
                )
                alert = make_roman_alert(
                    current_id, image_path, header, data, row, args.cutout_size,
                    include_cutouts=not args.no_cutouts,
                    previous_sources=roman_history.get(object_id),
                    coordinates=coordinates,
                    dia_object_id=dia_object_id,
                )
                roman_history.setdefault(object_id, []).append(alert["diaSource"])
            else:
                alert = make_alert(
                    alert_id=current_id,
                    include_history=args.include_history,
                    include_object=not args.no_object,
                    include_cutouts=not args.no_cutouts,
                    cutout_size=args.cutout_size,
                    object_id_base=args.object_id_base,
                    existing_object_id_base=args.existing_object_id_base,
                    existing_object_count=args.existing_object_count,
                )
            payload = encode_avro(schema, alert)
            pending.append((current_id, payload))

        pipe = r.pipeline(transaction=False)
        for current_id, payload in pending:
            created_utc = datetime.now(timezone.utc).isoformat().encode("utf-8")
            pipe.xadd(
                args.stream,
                {
                    b"schema": b"rapid.v01_00.alert",
                    b"schema_key": args.schema_key.encode("utf-8"),
                    b"diaSourceId": str(current_id).encode("utf-8"),
                    b"created_utc": created_utc,
                    b"payload": payload,
                },
                maxlen=None,
            )
            if args.telemetry_stream:
                pipe.xadd(
                    args.telemetry_stream,
                    {b"diaSourceId": str(current_id).encode("utf-8"), b"created_utc": created_utc},
                    maxlen=None,
                )
        pipe.execute()
        if args.source == "roman" and pending_positions:
            roman_position = pending_positions[-1] + 1
            r.set(args.roman_cursor_key, roman_position)

        count += len(pending)
        alert_id = int(pending[-1][0]) + 1
        if count % max(1, int(rate)) < len(pending) or count == max_alerts:
            suffix = f" worker={worker_index}" if args.workers > 1 else ""
            payload_kb = len(pending[-1][1]) / 1024
            print(
                f"sent={count} stream={args.stream}{suffix} "
                f"last_diaSourceId={alert_id - 1} payload_kb={payload_kb:.1f}",
                flush=True,
            )

        next_time += interval * len(pending)
        sleep_time = next_time - time.perf_counter()
        if sleep_time > 0:
            time.sleep(sleep_time)
        else:
            next_time = time.perf_counter()

    print(f"done sent={count} worker={worker_index}" if args.workers > 1 else f"done sent={count}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=float, required=True, help="Alerts per second")
    parser.add_argument(
        "--source", choices=("roman", "synthetic", "rapid-rally"),
        default=os.environ.get("PRODUCER_SOURCE", "roman"),
        help="Alert source (default: RomanTDS simulated images)",
    )
    parser.add_argument("--redis-host", default=db.REDIS["host"])
    parser.add_argument("--redis-port", type=int, default=db.REDIS["port"])
    parser.add_argument("--redis-db", type=int, default=db.REDIS["db"])
    parser.add_argument("--stream", default=db.REDIS_RAW_STREAM)
    parser.add_argument("--id-counter-key", default=DEFAULT_ID_COUNTER_KEY)
    parser.add_argument(
        "--roman-cursor-key", default="rapid:producer:roman_cursor",
        help="Redis key storing the next Roman truth position after restart",
    )
    parser.add_argument("--roman-images", default=os.environ.get("ROMAN_IMAGES", DEFAULT_ROMAN_IMAGES))
    parser.add_argument("--roman-truth", default=os.environ.get("ROMAN_TRUTH", DEFAULT_ROMAN_TRUTH))
    parser.add_argument(
        "--roman-max-sources-per-image", type=int, default=0,
        help="Roman truth detections per image; 0 means all (default: 0)",
    )
    parser.add_argument(
        "--roman-object-map-key", default=DEFAULT_ROMAN_OBJECT_MAP_KEY,
        help="Redis hash mapping Roman truth IDs to random DiaObject IDs",
    )
    parser.add_argument(
        "--roman-object-claims-key", default="rapid:producer:roman_object_id_claims",
        help="Redis set reserving random Roman DiaObject IDs",
    )
    parser.add_argument(
        "--telemetry-stream", default=None,
        help="Optional retained stream containing only emitted IDs and timestamps",
    )
    parser.add_argument("--max-alerts", type=int, default=0, help="0 means run forever")
    parser.add_argument(
        "--workers", type=int, default=1,
        help="Number of producer processes; finite runs split alert IDs across shards",
    )
    parser.add_argument(
        "--xadd-batch", type=int, default=1,
        help="Alerts per Redis pipeline transaction in each producer process",
    )
    parser.add_argument(
        "--start-id",
        type=int,
        default=None,
        help="First diaSourceId to emit; defaults to resuming after the stream's latest diaSourceId",
    )
    parser.add_argument(
        "--include-history", action="store_true",
        help="Include synthetic previous detections (disabled by default)",
    )
    parser.add_argument("--no-object", action="store_true")
    parser.add_argument(
        "--object-id-base", type=int, default=None,
        help="Deterministic base for generated diaObjectId values; benchmark use",
    )
    parser.add_argument(
        "--existing-object-id-base", type=int, default=None,
        help="Base diaObjectId for selecting objects preloaded in the benchmark database",
    )
    parser.add_argument(
        "--existing-object-count", type=int, default=None,
        help="Number of preloaded objects in the existing-object population",
    )
    parser.add_argument("--no-cutouts", action="store_true")
    parser.add_argument(
        "--cutout-size", type=int, default=128,
        help="Width and height of generated square FITS cutouts (default: 128)",
    )
    parser.add_argument("--schema-key", default="rapid:schema:v01_00")
    parser.add_argument(
        "--rally-root",
        default=os.environ.get("RALLY_ROOT", DEFAULT_RALLY_ROOT),
        help="Local root containing the downloaded RAPID Rally datasets",
    )
    parser.add_argument(
        "--rally-dataset",
        default=os.environ.get("RALLY_DATASET", "cosmos"),
        help="Dataset below --rally-root to replay",
    )
    parser.add_argument(
        "--rally-schema-key", default=DEFAULT_RALLY_SCHEMA_KEY,
        help="Redis key containing the native Rally Avro schema",
    )
    parser.add_argument(
        "--rally-cursor-key", default="rapid:producer:rally_cursor",
        help="Redis key storing the last successfully emitted archive position",
    )
    parser.add_argument(
        "--rally-resume", action="store_true",
        help="Resume from the Rally cursor stored in Redis",
    )
    parser.add_argument(
        "--rally-loop", action="store_true",
        help="Loop the selected Rally archive after reaching its end",
    )
    args = parser.parse_args()

    if args.rate <= 0:
        raise ValueError("--rate must be > 0")
    if args.workers <= 0 or args.xadd_batch <= 0 or args.cutout_size <= 0:
        raise ValueError("--workers, --xadd-batch, and --cutout-size must be > 0")
    if args.roman_max_sources_per_image < 0:
        raise ValueError("--roman-max-sources-per-image must be >= 0")

    if args.source == "rapid-rally":
        if args.workers != 1:
            raise ValueError("--workers is not supported with --source rapid-rally")
        produce_rally_stream(args)
        return

    schema = load_schema()

    r = redis.Redis(
        host=args.redis_host,
        port=args.redis_port,
        db=args.redis_db,
        decode_responses=False,
    )

    r.ping()
    r.set(args.schema_key, json.dumps(schema).encode("utf-8"))
    alert_id, start_mode = resolve_start_id(r, args.stream, args.start_id)
    initialize_id_counter(r, args.id_counter_key, alert_id)
    counter_value = r.get(args.id_counter_key)
    if counter_value is not None:
        alert_id = int(counter_value) + 1

    print(
        f"producer source={args.source} stream={args.stream} "
        f"start_diaSourceId={alert_id} mode={start_mode}",
        flush=True,
    )

    if args.workers == 1:
        produce_stream(args, schema, alert_id, args.max_alerts, args.rate)
        return

    counts = []
    if args.max_alerts:
        base, remainder = divmod(args.max_alerts, args.workers)
        counts = [base + (index < remainder) for index in range(args.workers)]
    else:
        counts = [0] * args.workers
    processes = []
    for index, count in enumerate(counts):
        process = multiprocessing.Process(
            target=produce_stream,
            args=(
                args, schema, alert_id + sum(counts[:index]), count,
                args.rate / args.workers, index,
            ),
        )
        process.start()
        processes.append(process)
    for process in processes:
        process.join()
    if any(process.exitcode != 0 for process in processes):
        raise SystemExit("one or more producer workers failed")


if __name__ == "__main__":
    main()
