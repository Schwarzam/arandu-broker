#!/usr/bin/env python3
"""Durable Redis delivery queue -> ADSS / AI-Scope publisher.

This is deliberately separate from the Postgres ingest worker.  The ingest
worker ACKs its source only after committing to Postgres and durably enqueuing
here; an unavailable external service therefore affects this queue alone.
"""

import argparse
import signal
import sys
import time

import redis

from arandu import db, metrics
from arandu.kafka_speaker import KafkaSpeaker
from arandu.speaker import Speaker
from arandu.worker import decode_message, default_consumer_name


STOP = False


def handle_stop(signum, frame):
    global STOP
    STOP = True


signal.signal(signal.SIGINT, handle_stop)
signal.signal(signal.SIGTERM, handle_stop)


def acknowledge_and_delete(client, stream, group, message_ids):
    client.xack(stream, group, *message_ids)
    return client.xdel(stream, *message_ids)


def publish(r, schema_cache, speaker, messages):
    """Publish a queue batch; return IDs only when the endpoint accepts it."""
    decoded = []
    metrics.incr(r, metrics.SPEAKER_METRICS_KEY, "messages_seen", len(messages))
    for msg_id, fields in messages:
        try:
            decoded.append((msg_id, decode_message(r, schema_cache, fields)))
        except Exception as exc:  # noqa: BLE001 - preserve malformed payload for investigation
            metrics.incr(r, metrics.SPEAKER_METRICS_KEY, "decode_failed")
            print(f"ERROR delivery decode {msg_id!r}: {exc}", file=sys.stderr, flush=True)

    if not decoded:
        return []
    records = [
        {
            "alert": payload["alert"],
            "metadata": payload["metadata"],
            "provenance": payload.get("provenance", {}),
        }
        for _msg_id, payload in decoded
    ]
    metrics.incr(r, metrics.SPEAKER_METRICS_KEY, "publish_attempted", len(records))
    try:
        accepted = speaker.publish_routed_batch(records)
    except Exception as exc:  # noqa: BLE001 - retry later through XAUTOCLAIM
        metrics.incr(r, metrics.SPEAKER_METRICS_KEY, "publish_failed")
        print(f"ERROR final alert publish ({len(records)} alerts): {exc}", file=sys.stderr, flush=True)
        return []
    metrics.incr(r, metrics.SPEAKER_METRICS_KEY, "published_messages", accepted)
    metrics.incr(r, metrics.SPEAKER_METRICS_KEY, "published_batches", speaker.last_publish_batches)
    return [msg_id for msg_id, _payload in decoded]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--consumer", default=default_consumer_name("speaker"))
    parser.add_argument("--stream", default=db.REDIS_DELIVERY_STREAM)
    parser.add_argument("--group", default=db.REDIS_DELIVERY_GROUP)
    parser.add_argument("--batch", type=int, default=50)
    parser.add_argument("--block-ms", type=int, default=5000)
    parser.add_argument("--min-idle-ms", type=int, default=db.SPEAKER_MIN_IDLE_MS)
    args = parser.parse_args()

    r = redis.Redis(**db.REDIS, decode_responses=False)
    r.ping()
    if not db.SPEAKER_ENABLED:
        print("speaker disabled; exiting", flush=True)
        return
    if db.SPEAKER_TRANSPORT == "kafka":
        speaker = KafkaSpeaker(
            db.KAFKA_BOOTSTRAP_SERVERS, source=db.SPEAKER_SOURCE,
            category=db.SPEAKER_CATEGORY, topic_rules=db.SPEAKER_TOPIC_RULES,
            cutout_base_url=db.CUTOUT_BASE_URL, topic_prefix=db.KAFKA_TOPIC_PREFIX,
            client_id=db.KAFKA_CLIENT_ID, timeout=db.KAFKA_DELIVERY_TIMEOUT_SECONDS,
            security_protocol=db.KAFKA_SECURITY_PROTOCOL,
            sasl_mechanism=db.KAFKA_SASL_MECHANISM,
            sasl_username=db.KAFKA_SASL_USERNAME,
            sasl_password=db.KAFKA_SASL_PASSWORD,
        )
    else:
        speaker = Speaker(
            db.SPEAKER_ENDPOINT, db.SPEAKER_TOKEN, base_url=db.SPEAKER_BASE_URL,
            username=db.SPEAKER_USERNAME, password=db.SPEAKER_PASSWORD,
            source=db.SPEAKER_SOURCE, category=db.SPEAKER_CATEGORY,
            topic_rules=db.SPEAKER_TOPIC_RULES, cutout_base_url=db.CUTOUT_BASE_URL,
            chunk_size=db.SPEAKER_CHUNK_SIZE, timeout=db.SPEAKER_TIMEOUT,
            login_refresh_seconds=db.SPEAKER_LOGIN_REFRESH_SECONDS,
        )
    metrics.set_text(r, metrics.SPEAKER_METRICS_KEY, "enabled", True)
    metrics.set_runtime(r, metrics.SPEAKER_METRICS_KEY, consumer=args.consumer,
                        stream=args.stream, group=args.group)
    try:
        r.xgroup_create(args.stream, args.group, id="0", mkstream=True)
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise

    schema_cache = {}
    print(
        f"speaker {args.consumer}: {args.stream} (group {args.group}, "
        f"transport={db.SPEAKER_TRANSPORT})",
        flush=True,
    )
    next_reclaim_at = time.monotonic()
    while not STOP:
        if time.monotonic() >= next_reclaim_at:
            _cursor, claimed, _deleted = r.xautoclaim(
                args.stream, args.group, args.consumer,
                min_idle_time=args.min_idle_ms, start_id="0-0", count=args.batch,
            )
            ids = publish(r, schema_cache, speaker, claimed)
            if ids:
                acknowledge_and_delete(r, args.stream, args.group, ids)
            next_reclaim_at = time.monotonic() + max(1, args.min_idle_ms / 1000)
        response = r.xreadgroup(args.group, args.consumer, {args.stream: ">"},
                                count=args.batch, block=args.block_ms)
        for _stream, messages in response or []:
            ids = publish(r, schema_cache, speaker, messages)
            if ids:
                acknowledge_and_delete(r, args.stream, args.group, ids)


if __name__ == "__main__":
    main()
