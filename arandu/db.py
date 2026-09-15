"""Shared config + Peewee database, loaded from the repository .env."""

import json
import os
from pathlib import Path

from dotenv import load_dotenv
from peewee import PostgresqlDatabase

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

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
REDIS_RAW_STREAM = os.getenv("REDIS_RAW_STREAM", os.getenv("REDIS_STREAM", "rapid:alerts"))
REDIS_ENRICHED_STREAM = os.getenv("REDIS_ENRICHED_STREAM", "rapid:alerts:enriched")
REDIS_ENRICH_GROUP = os.getenv("REDIS_ENRICH_GROUP", "alert_enrich")
REDIS_INGEST_GROUP = os.getenv("REDIS_INGEST_GROUP", os.getenv("REDIS_GROUP", "db_ingest"))
REDIS_STREAM = REDIS_RAW_STREAM
REDIS_GROUP = REDIS_INGEST_GROUP

# Cutouts: written to disk under CUTOUT_DIR, served by nginx at CUTOUT_BASE_URL.
CUTOUT_DIR = os.getenv("CUTOUT_DIR", "/home/astrodados4/arandu/data/cutouts")
CUTOUT_BASE_URL = os.getenv("CUTOUT_BASE_URL", "http://localhost:8080/cutouts")
SAVE_CUTOUTS = os.getenv("SAVE_CUTOUTS", "true").lower() in ("1", "true", "yes", "on")

# Final delivery stage.  It is opt-in so a local pipeline never accidentally
# publishes to an external alert service.
SPEAKER_ENABLED = os.getenv("SPEAKER_ENABLED", "false").lower() in ("1", "true", "yes", "on")
SPEAKER_ENDPOINT = os.getenv(
    "SPEAKER_ENDPOINT",
    "https://ai-scope.cbpf.br/adss/v1/alerts/ingest/bulk",
)
SPEAKER_TOKEN = os.getenv("SPEAKER_TOKEN", "")
SPEAKER_BASE_URL = os.getenv("SPEAKER_BASE_URL", "https://ai-scope.cbpf.br")
SPEAKER_USERNAME = os.getenv("SPEAKER_USERNAME", "")
SPEAKER_PASSWORD = os.getenv("SPEAKER_PASSWORD", "")
SPEAKER_SOURCE = os.getenv("SPEAKER_SOURCE", "RAPID")
SPEAKER_CATEGORY = os.getenv("SPEAKER_CATEGORY", "all")
# Admin-owned routing policy. Keys are enricher names and values map a model
# label (or "*") to one or more pre-created ADSS categories.  Example:
# {"simple-transient-classifier":{"high_confidence_transient":"rapid-high"}}
SPEAKER_TOPIC_RULES = json.loads(os.getenv("SPEAKER_TOPIC_RULES", "{}"))
if not isinstance(SPEAKER_TOPIC_RULES, dict):
    raise ValueError("SPEAKER_TOPIC_RULES must be a JSON object")
SPEAKER_CHUNK_SIZE = int(os.getenv("SPEAKER_CHUNK_SIZE", "200"))
SPEAKER_TIMEOUT = float(os.getenv("SPEAKER_TIMEOUT", "30"))
SPEAKER_LOGIN_REFRESH_SECONDS = int(
    os.getenv("SPEAKER_LOGIN_REFRESH_SECONDS", str(7 * 60 * 60 + 45 * 60))
)
