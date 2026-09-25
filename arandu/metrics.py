"""Shared Redis metrics helpers for pipeline workers."""

from datetime import datetime, timezone

from arandu import db

METRICS_PREFIX = "arandu:metrics"
ENRICHER_METRICS_KEY = f"{METRICS_PREFIX}:enricher"
INGEST_METRICS_KEY = f"{METRICS_PREFIX}:worker"
SPEAKER_METRICS_KEY = f"{METRICS_PREFIX}:speaker"


def incr(redis_client, key, field, amount=1):
    redis_client.hincrby(key, field, amount)


def incr_float(redis_client, key, field, amount):
    redis_client.hincrbyfloat(key, field, amount)


def enricher_plugin_key(name):
    """Metrics key for one community enricher (names stay human-readable)."""
    return f"{METRICS_PREFIX}:enricher:plugin:{name}"


def set_text(redis_client, key, field, value):
    if value is None:
        redis_client.hdel(key, field)
        return
    if isinstance(value, bytes):
        value = value.decode("utf-8")
    redis_client.hset(key, field, str(value))


def set_runtime(redis_client, key, *, consumer=None, stream=None, group=None):
    set_text(redis_client, key, "consumer", consumer)
    set_text(redis_client, key, "stream", stream)
    set_text(redis_client, key, "group", group)
    set_text(redis_client, key, "started_at", datetime.now(timezone.utc).isoformat())


def load_hash(redis_client, key):
    raw = redis_client.hgetall(key)
    metrics = {}
    for field, value in raw.items():
        if isinstance(field, bytes):
            field = field.decode("utf-8")
        if isinstance(value, bytes):
            value = value.decode("utf-8")
        try:
            metrics[field] = int(value)
        except (TypeError, ValueError):
            metrics[field] = value
    return metrics
