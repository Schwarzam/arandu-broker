"""Recovery for the built-in RAPID Avro writer schema."""

import json
import logging


DEFAULT_SCHEMA_KEY = "rapid:schema:v01_00"
logger = logging.getLogger(__name__)


def get_writer_schema(client, cache, schema_key):
    """Read a schema from Redis, restoring the built-in RAPID schema if absent."""
    if schema_key in cache:
        return cache[schema_key]

    raw = client.get(schema_key)
    if raw is None and schema_key == DEFAULT_SCHEMA_KEY:
        # The producer and both consumers ship this versioned schema.  Redis is
        # a cache for it, not the sole copy, so restore it rather than wedging
        # every pending alert when the key is removed.
        from arandu.producer import load_schema

        raw = json.dumps(load_schema()).encode("utf-8")
        client.set(schema_key, raw, nx=True)
        raw = client.get(schema_key)
        logger.warning("schema_restored key=%s source=local_builtin", schema_key)

    if raw is None:
        raise RuntimeError(f"Avro schema not found at Redis key {schema_key!r}")
    cache[schema_key] = json.loads(raw)
    return cache[schema_key]
