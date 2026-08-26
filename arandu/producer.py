#!/usr/bin/env python3
"""
Generate synthetic RAPID v01.00 alert packets with 128x128 FITS cutouts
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
import os
import random
import signal
import time
from datetime import datetime, timezone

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


def handle_stop(signum, frame):
    global STOP
    STOP = True


signal.signal(signal.SIGINT, handle_stop)
signal.signal(signal.SIGTERM, handle_stop)


def _field_get(fields, key):
    if key in fields:
        return fields[key]
    return fields.get(key.encode("utf-8"))


def resolve_start_id(client, stream, requested_start_id):
    """Pick the first diaSourceId for this run.

    Explicit --start-id wins. Otherwise, resume after the newest diaSourceId
    already present in the target stream, falling back to the historical seed
    when the stream is empty.
    """
    if requested_start_id is not None:
        return requested_start_id, "cli"

    latest = client.xrevrange(stream, count=1)
    if latest:
        _msg_id, fields = latest[0]
        raw_dia_source_id = _field_get(fields, "diaSourceId")
        if raw_dia_source_id is not None:
            return int(raw_dia_source_id) + 1, "stream"

    return DEFAULT_START_ID, "default"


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


def make_fits_cutout_bytes(size=128):
    data = np.random.normal(loc=0.0, scale=1.0, size=(size, size)).astype(np.float32)

    cx = random.randint(size // 4, 3 * size // 4)
    cy = random.randint(size // 4, 3 * size // 4)
    amp = random.uniform(20.0, 200.0)
    sigma = random.uniform(1.2, 3.0)

    yy, xx = np.mgrid[0:size, 0:size]
    data += amp * np.exp(-((xx - cx) ** 2 + (yy - cy) ** 2) / (2.0 * sigma**2))

    buf = io.BytesIO()
    fits.PrimaryHDU(data).writeto(buf)
    return buf.getvalue()


def mjd_now():
    unix = time.time()
    return unix / 86400.0 + 40587.0


def make_dia_source(alert_id, object_id=None):
    band = random.choice(ROMAN_FILTERS)
    flux = 10 ** random.uniform(2.0, 4.2)
    flux_err = flux / random.uniform(5.0, 80.0)
    snr = flux / flux_err
    ra = random.uniform(0.0, 360.0)
    dec = random.uniform(-60.0, 20.0)
    sca = random.randint(1, 18)
    expid = alert_id // 1_000_000

    return {
        "diaSourceId": int(alert_id),
        "visit": int(expid),
        "detector": int(sca),
        "diaObjectId": object_id,
        "ssObjectId": None,
        "parentDiaSourceId": None,
        "midpointMjdTai": float(mjd_now()),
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


def make_dia_object(object_id, ra, dec, current_mjd):
    obj = {
        "diaObjectId": int(object_id),
        "ra": float(ra),
        "dec": float(dec),
        "raErr": None,
        "decErr": None,
        "nDiaSources": random.randint(1, 500),
        "firstDiaSourceMjdTai": current_mjd - random.uniform(1.0, 365.0),
        "lastDiaSourceMjdTai": current_mjd,
        "validityStartMjdTai": current_mjd,
    }

    for band in ROMAN_FILTERS:
        n = random.randint(0, 80)
        if n == 0:
            obj[f"{band}PsfFluxMean"] = None
            obj[f"{band}PsfFluxSigma"] = None
            obj[f"{band}PsfFluxNdata"] = None
            obj[f"{band}PsfFluxMin"] = None
            obj[f"{band}PsfFluxMax"] = None
        else:
            mean = 10 ** random.uniform(2.0, 4.0)
            sigma = mean * random.uniform(0.05, 0.5)
            obj[f"{band}PsfFluxMean"] = float(mean)
            obj[f"{band}PsfFluxSigma"] = float(sigma)
            obj[f"{band}PsfFluxNdata"] = int(n)
            obj[f"{band}PsfFluxMin"] = float(max(0.1, mean - 2 * sigma))
            obj[f"{band}PsfFluxMax"] = float(mean + 2 * sigma)

    return obj


def make_alert(alert_id, include_history=True, include_object=True, include_cutouts=True):
    object_id = random.randint(10_000_000, 99_999_999) if include_object else None
    dia_source = make_dia_source(alert_id, object_id=object_id)

    prv_sources = None
    if include_history and object_id is not None:
        n_prev = random.randint(0, 30)
        prv_sources = []
        for i in range(n_prev):
            prev_id = object_id * 1_000 + i
            prev = make_dia_source(prev_id, object_id=object_id)
            prev["ra"] = dia_source["ra"] + random.uniform(-1e-5, 1e-5)
            prev["dec"] = dia_source["dec"] + random.uniform(-1e-5, 1e-5)
            prev["midpointMjdTai"] = dia_source["midpointMjdTai"] - random.uniform(1.0, 365.0)
            prv_sources.append(prev)
        if not prv_sources:
            prv_sources = None

    dia_object = None
    if include_object and object_id is not None:
        dia_object = make_dia_object(
            object_id=object_id,
            ra=dia_source["ra"],
            dec=dia_source["dec"],
            current_mjd=dia_source["midpointMjdTai"],
        )

    if include_cutouts:
        cutout_difference = make_fits_cutout_bytes(128)
        cutout_science = make_fits_cutout_bytes(128)
        cutout_template = make_fits_cutout_bytes(128)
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


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=float, required=True, help="Alerts per second")
    parser.add_argument("--redis-host", default=db.REDIS["host"])
    parser.add_argument("--redis-port", type=int, default=db.REDIS["port"])
    parser.add_argument("--redis-db", type=int, default=db.REDIS["db"])
    parser.add_argument("--stream", default=db.REDIS_RAW_STREAM)
    parser.add_argument("--max-alerts", type=int, default=0, help="0 means run forever")
    parser.add_argument(
        "--start-id",
        type=int,
        default=None,
        help="First diaSourceId to emit; defaults to resuming after the stream's latest diaSourceId",
    )
    parser.add_argument("--no-history", action="store_true")
    parser.add_argument("--no-object", action="store_true")
    parser.add_argument("--no-cutouts", action="store_true")
    parser.add_argument("--schema-key", default="rapid:schema:v01_00")
    args = parser.parse_args()

    if args.rate <= 0:
        raise ValueError("--rate must be > 0")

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

    print(
        f"producer stream={args.stream} start_diaSourceId={alert_id} mode={start_mode}",
        flush=True,
    )

    interval = 1.0 / args.rate
    next_time = time.perf_counter()

    count = 0

    while not STOP:
        if args.max_alerts and count >= args.max_alerts:
            break

        alert = make_alert(
            alert_id=alert_id,
            include_history=not args.no_history,
            include_object=not args.no_object,
            include_cutouts=not args.no_cutouts,
        )

        payload = encode_avro(schema, alert)

        r.xadd(
            args.stream,
            {
                b"schema": b"rapid.v01_00.alert",
                b"schema_key": args.schema_key.encode("utf-8"),
                b"diaSourceId": str(alert_id).encode("utf-8"),
                b"created_utc": datetime.now(timezone.utc).isoformat().encode("utf-8"),
                b"payload": payload,
            },
            maxlen=None,
        )

        count += 1
        alert_id += 1

        if count % max(1, int(args.rate)) == 0:
            print(
                f"sent={count} stream={args.stream} "
                f"last_diaSourceId={alert_id - 1} "
                f"payload_kb={len(payload) / 1024:.1f}",
                flush=True,
            )

        next_time += interval
        sleep_time = next_time - time.perf_counter()
        if sleep_time > 0:
            time.sleep(sleep_time)
        else:
            next_time = time.perf_counter()

    print(f"done sent={count}")


if __name__ == "__main__":
    main()
