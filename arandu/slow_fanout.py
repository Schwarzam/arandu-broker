"""Fan every slow alert into one independent Redis stream per model."""

import argparse
import json
import re
import signal
import sys

import redis

from arandu import db
from arandu.enricher import acknowledge_and_delete, default_consumer_name

STOP = False
TARGET_NAME = re.compile(r"^[A-Za-z0-9_-]+$")


def handle_stop(_signum, _frame):
    global STOP
    STOP = True


signal.signal(signal.SIGINT, handle_stop)
signal.signal(signal.SIGTERM, handle_stop)


def target_streams(targets, prefix):
    if not targets:
        raise ValueError("at least one slow-enrichment target is required")
    if not all(TARGET_NAME.fullmatch(name) for name in targets):
        raise ValueError("slow-enrichment target names may contain only letters, numbers, _ and -")
    return {name: f"{prefix}{name}" for name in targets}


def drain(client, args, messages):
    acknowledged = []
    for message_id, fields in messages:
        try:
            pipe = client.pipeline(transaction=True)
            for name, stream in args.target_streams.items():
                target_fields = dict(fields)
                target_fields[b"slow_target"] = name.encode("utf-8")
                pipe.xadd(stream, target_fields)
            pipe.execute()
            acknowledged.append(message_id)
        except Exception as exc:  # noqa: BLE001
            print(f"ERROR slow fan-out {message_id!r}: {exc}", file=sys.stderr, flush=True)
    return acknowledged


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--consumer", default=default_consumer_name("slow-fanout"))
    parser.add_argument("--stream", default=db.REDIS_SLOW_ENRICHMENT_STREAM)
    parser.add_argument("--group", default=db.REDIS_SLOW_FANOUT_GROUP)
    parser.add_argument("--targets", default=json.dumps(db.SLOW_ENRICHMENT_TARGETS))
    parser.add_argument("--target-prefix", default=db.REDIS_SLOW_TARGET_PREFIX)
    parser.add_argument("--batch", type=int, default=100)
    parser.add_argument("--block-ms", type=int, default=5000)
    parser.add_argument("--min-idle-ms", type=int, default=60000)
    args = parser.parse_args()
    try:
        targets = json.loads(args.targets)
    except json.JSONDecodeError as exc:
        raise ValueError("--targets must be a JSON object") from exc
    if not isinstance(targets, dict) or not all(isinstance(plugin, str) for plugin in targets.values()):
        raise ValueError("--targets must map target names to plugin paths")
    args.target_streams = target_streams(targets, args.target_prefix)

    client = redis.Redis(**db.REDIS, decode_responses=False)
    try:
        client.xgroup_create(args.stream, args.group, id="0", mkstream=True)
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise
    print(f"slow fan-out {args.stream} -> {args.target_streams}", flush=True)
    while not STOP:
        _cursor, claimed, _deleted = client.xautoclaim(
            args.stream, args.group, args.consumer, args.min_idle_ms, "0-0", count=args.batch,
        )
        messages = claimed
        if not messages:
            response = client.xreadgroup(args.group, args.consumer, {args.stream: ">"},
                                         count=args.batch, block=args.block_ms)
            messages = response[0][1] if response else []
        ids = drain(client, args, messages)
        if ids:
            acknowledge_and_delete(client, args.stream, args.group, ids)


if __name__ == "__main__":
    main()
