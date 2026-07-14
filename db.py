"""Shared config + Peewee database, loaded from .env."""

import os
from pathlib import Path

from dotenv import load_dotenv
from peewee import PostgresqlDatabase

load_dotenv(Path(__file__).with_name(".env"))

SCHEMA = os.getenv("PG_SCHEMA", "arandu")

# Peewee database (uses psycopg2 under the hood). autorollback keeps the
# connection usable after a failed query instead of leaving an aborted txn.
database = PostgresqlDatabase(
    os.getenv("PGDATABASE", "postgres"),
    host=os.getenv("PGHOST", "orion.cbpf.br"),
    port=int(os.getenv("PGPORT", "4321")),
    user=os.getenv("PGUSER", "cbpfuser"),
    password=os.getenv("PGPASSWORD", ""),
    autorollback=True,
)

REDIS = dict(
    host=os.getenv("REDIS_HOST", "localhost"),
    port=int(os.getenv("REDIS_PORT", "6379")),
    db=int(os.getenv("REDIS_DB", "0")),
)
REDIS_STREAM = os.getenv("REDIS_STREAM", "rapid:alerts")
REDIS_GROUP = os.getenv("REDIS_GROUP", "db_ingest")

# Cutouts: written to disk under CUTOUT_DIR, served by nginx at CUTOUT_BASE_URL.
CUTOUT_DIR = os.getenv("CUTOUT_DIR", str(Path(__file__).with_name("data") / "cutouts"))
CUTOUT_BASE_URL = os.getenv("CUTOUT_BASE_URL", "http://localhost:8080/cutouts")
SAVE_CUTOUTS = os.getenv("SAVE_CUTOUTS", "true").lower() in ("1", "true", "yes", "on")
