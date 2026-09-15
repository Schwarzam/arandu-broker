#!/usr/bin/env python3
"""Seed Postgres with coherent synthetic alerts spanning the last N days.

Examples:
    python3 scripts/seed_fake_data.py --days 30
    python3 scripts/seed_fake_data.py --days 7 --alerts-per-day 50 --no-cutouts

The command only inserts new primary keys; it never deletes or updates
existing records.  It writes directly to Postgres, so Redis and a worker are
not required for this bootstrap operation.
"""

import argparse
import random
import sys
from datetime import datetime, timezone
from pathlib import Path

# Permit both ``python scripts/seed_fake_data.py`` and module-style execution
# without requiring the package to be installed first.
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from peewee import fn

from arandu import db
from arandu import models as m
from arandu.producer import DEFAULT_START_ID, make_alert, mjd_now
from arandu.worker import ingest_batch


def datetime_from_mjd(mjd):
    return datetime.fromtimestamp((mjd - 40587.0) * 86400.0, tz=timezone.utc)


def next_source_id(requested_start_id):
    if requested_start_id is not None:
        return requested_start_id
    maximum = m.DiaSource.select(fn.MAX(m.DiaSource.dia_source_id)).scalar()
    return max(DEFAULT_START_ID, (maximum or DEFAULT_START_ID - 1) + 1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=float, required=True, help="Lookback period in days")
    parser.add_argument("--alerts-per-day", type=int, default=24)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--start-id", type=int, default=None)
    parser.add_argument("--seed", type=int, default=None, help="Random seed for reproducibility")
    parser.add_argument("--cutout-dir", default=db.CUTOUT_DIR)
    parser.add_argument("--cutout-base-url", default=db.CUTOUT_BASE_URL)
    cutouts = parser.add_mutually_exclusive_group()
    cutouts.add_argument("--cutouts", dest="save_cutouts", action="store_true", default=db.SAVE_CUTOUTS)
    cutouts.add_argument("--no-cutouts", dest="save_cutouts", action="store_false")
    args = parser.parse_args()

    if args.days <= 0:
        parser.error("--days must be > 0")
    if args.alerts_per_day <= 0 or args.batch_size <= 0:
        parser.error("--alerts-per-day and --batch-size must be > 0")
    if args.seed is not None:
        random.seed(args.seed)

    total = max(1, round(args.days * args.alerts_per_day))
    newest_mjd = mjd_now()
    oldest_mjd = newest_mjd - args.days

    db.database.connect(reuse_if_open=True)
    try:
        source_id = next_source_id(args.start_id)
        alerts = []
        for index in range(total):
            # Stratification guarantees coverage over the full requested range,
            # while the jitter avoids an artificial regular cadence.
            fraction = (index + random.random()) / total
            observation_mjd = oldest_mjd + fraction * args.days
            alert = make_alert(source_id + index, observation_mjd=observation_mjd)
            alert["_ingested_at"] = datetime_from_mjd(observation_mjd)
            alerts.append(alert)

        for start in range(0, total, args.batch_size):
            batch = alerts[start:start + args.batch_size]
            ingest_batch(batch, args.save_cutouts, args.cutout_dir, args.cutout_base_url)
            print(f"inserted={min(start + len(batch), total)}/{total}", flush=True)
    finally:
        db.database.close()

    print(
        f"done alerts={total} source_ids={source_id}-{source_id + total - 1} "
        f"mjd={oldest_mjd:.5f}..{newest_mjd:.5f}",
        flush=True,
    )


if __name__ == "__main__":
    main()
