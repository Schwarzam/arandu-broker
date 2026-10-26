"""Typed runtime configuration loaded from the repository's ``.env`` file.

Keep deployment-specific values in ``.env`` (starting from ``.env.example``),
not in this module. Defaults below are deliberately local and safe; Docker
Compose overrides ``REDIS_HOST`` for its application containers.
"""

import json
import os
from pathlib import Path

from dotenv import load_dotenv
from peewee import PostgresqlDatabase

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")


def env(name, default=""):
    """Return one environment value, treating an unset value as ``default``."""
    return os.getenv(name, default)


def env_int(name, default):
    try:
        return int(env(name, str(default)))
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc


def env_float(name, default):
    try:
        return float(env(name, str(default)))
    except ValueError as exc:
        raise ValueError(f"{name} must be a number") from exc


def env_bool(name, default=False):
    value = env(name, str(default)).strip().lower()
    if value in {"1", "true", "yes", "on"}:
        return True
    if value in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{name} must be one of true/false, yes/no, on/off, or 1/0")


def env_json_object(name, default="{}"):
    try:
        value = json.loads(env(name, default))
    except json.JSONDecodeError as exc:
        raise ValueError(f"{name} must contain valid JSON") from exc
    if not isinstance(value, dict):
        raise ValueError(f"{name} must be a JSON object")
    return value


# PostgreSQL
SCHEMA = env("PG_SCHEMA", "arandu")
database = PostgresqlDatabase(
    env("PGDATABASE", "postgres"),
    host=env("PGHOST", "localhost"),
    port=env_int("PGPORT", 5432),
    user=env("PGUSER", "postgres"),
    password=env("PGPASSWORD"),
    autorollback=True,
)
PG_STATEMENT_TIMEOUT_MS = env_int("PG_STATEMENT_TIMEOUT_MS", 30000)

# Redis streams and consumer groups
REDIS = {
    "host": env("REDIS_HOST", "localhost"),
    "port": env_int("REDIS_PORT", 6379),
    "db": env_int("REDIS_DB", 0),
}
REDIS_RAW_STREAM = env("REDIS_RAW_STREAM", env("REDIS_STREAM", "rapid:alerts"))
REDIS_ENRICHED_STREAM = env("REDIS_ENRICHED_STREAM", "rapid:alerts:enriched")
REDIS_DELIVERY_STREAM = env("REDIS_DELIVERY_STREAM", "rapid:alerts:delivery")
REDIS_SLOW_ENRICHMENT_STREAM = env("REDIS_SLOW_ENRICHMENT_STREAM", "rapid:alerts:slow-enrichment")
REDIS_ENRICHMENT_RESULT_STREAM = env("REDIS_ENRICHMENT_RESULT_STREAM", "rapid:alerts:enrichment-results")
REDIS_SLOW_TARGET_PREFIX = env("REDIS_SLOW_TARGET_PREFIX", "rapid:alerts:slow:")
REDIS_ENRICH_GROUP = env("REDIS_ENRICH_GROUP", "alert_enrich")
REDIS_INGEST_GROUP = env("REDIS_INGEST_GROUP", env("REDIS_GROUP", "db_ingest"))
REDIS_DELIVERY_GROUP = env("REDIS_DELIVERY_GROUP", "alert_delivery")
REDIS_SLOW_ENRICH_GROUP = env("REDIS_SLOW_ENRICH_GROUP", "slow_enrich")
REDIS_SLOW_FANOUT_GROUP = env("REDIS_SLOW_FANOUT_GROUP", "slow_fanout")
REDIS_ENRICHMENT_RESULT_GROUP = env("REDIS_ENRICHMENT_RESULT_GROUP", "enrichment_result_ingest")
SLOW_ENRICHMENT_ENABLED = env_bool("SLOW_ENRICHMENT_ENABLED", False)
SLOW_ENRICHMENT_TARGETS = env_json_object("SLOW_ENRICHMENT_TARGETS")
# Backward-compatible aliases for older callers.
REDIS_STREAM = REDIS_RAW_STREAM
REDIS_GROUP = REDIS_INGEST_GROUP

# Local alert artifacts
CUTOUT_DIR = env("CUTOUT_DIR", "/app/data/cutouts")
CUTOUT_BASE_URL = env("CUTOUT_BASE_URL", "http://localhost:8080/cutouts")
SAVE_CUTOUTS = env_bool("SAVE_CUTOUTS", True)

# Optional final ADSS / AI-scope delivery
SPEAKER_ENABLED = env_bool("SPEAKER_ENABLED", False)
SPEAKER_ENDPOINT = env("SPEAKER_ENDPOINT", "https://ai-scope.cbpf.br/adss/v1/alerts/ingest/bulk")
SPEAKER_TOKEN = env("SPEAKER_TOKEN")
SPEAKER_BASE_URL = env("SPEAKER_BASE_URL", "https://ai-scope.cbpf.br")
SPEAKER_USERNAME = env("SPEAKER_USERNAME")
SPEAKER_PASSWORD = env("SPEAKER_PASSWORD")
SPEAKER_SOURCE = env("SPEAKER_SOURCE", "RAPID")
SPEAKER_CATEGORY = env("SPEAKER_CATEGORY", "all")
SPEAKER_TOPIC_RULES = env_json_object("SPEAKER_TOPIC_RULES")
SPEAKER_CHUNK_SIZE = env_int("SPEAKER_CHUNK_SIZE", 200)
SPEAKER_TIMEOUT = env_float("SPEAKER_TIMEOUT", 30)
SPEAKER_LOGIN_REFRESH_SECONDS = env_int(
    "SPEAKER_LOGIN_REFRESH_SECONDS", 7 * 60 * 60 + 45 * 60
)
SPEAKER_MIN_IDLE_MS = env_int("SPEAKER_MIN_IDLE_MS", 60000)
SPEAKER_TRANSPORT = env("SPEAKER_TRANSPORT", "http").lower()
if SPEAKER_TRANSPORT not in {"http", "kafka"}:
    raise ValueError("SPEAKER_TRANSPORT must be 'http' or 'kafka'")

# Direct AI-Scope Kafka delivery. The speaker container must be attached to the
# AI-Scope Kafka network; this repository intentionally does not run a broker.
KAFKA_BOOTSTRAP_SERVERS = env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC_PREFIX = env("KAFKA_TOPIC_PREFIX", "alerts.category.")
KAFKA_CLIENT_ID = env("KAFKA_CLIENT_ID", "arandu")
KAFKA_SECURITY_PROTOCOL = env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
KAFKA_SASL_MECHANISM = env("KAFKA_SASL_MECHANISM")
KAFKA_SASL_USERNAME = env("KAFKA_SASL_USERNAME")
KAFKA_SASL_PASSWORD = env("KAFKA_SASL_PASSWORD")
KAFKA_DELIVERY_TIMEOUT_SECONDS = env_float("KAFKA_DELIVERY_TIMEOUT_SECONDS", 30)

# Optional identifier recorded with every alert delivered to AI-Scope.  Set it
# once per benchmark or observing run; an unset value is simply omitted.
ARANDU_RUN_ID = env("ARANDU_RUN_ID")
