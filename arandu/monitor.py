#!/usr/bin/env python3
"""Live monitor / benchmark for the whole arandu alert pipeline.

Refreshes in place and shows:
  - Redis .... ingest-stream length, total entries added, per-group pending & lag
  - Postgres . row counts per arandu table and live insert rate
  - Cutouts .. object directories on disk (and total size with --disk)
  - Pipeline . raw-producer rates plus ingest backlog and lifetime ingest deficit

Everything is read using the shared config in db.py (.env).

Run:
    python3 -m arandu.monitor                 # live dashboard, refresh every 5s
    python3 -m arandu.monitor --interval 2    # slower refresh
    python3 -m arandu.monitor --once          # single snapshot, then exit
    python3 -m arandu.monitor --exact         # exact SELECT count(*) (slower, precise)
    python3 -m arandu.monitor --disk          # also walk cutout dir for total size
"""

import argparse
import json
import os
import time
from collections import OrderedDict
from datetime import datetime, timezone

import redis
from rich import box
from rich.console import Console, Group
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from arandu import db
from arandu import metrics

TABLES = [
    "dia_object",
    "dia_source",
    "dia_forced_source",
    "mpc_orbits",
    "alert",
    "ss_source",
    "enrichment",
]


def human(n):
    n = float(n)
    for unit in ("", "K", "M", "B"):
        if abs(n) < 1000:
            return f"{n:.0f}{unit}" if unit == "" else f"{n:.2f}{unit}"
        n /= 1000
    return f"{n:.2f}T"


def human_bytes(b):
    b = float(b)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(b) < 1024:
            return f"{b:.0f} {unit}" if unit == "B" else f"{b:.1f} {unit}"
        b /= 1024
    return f"{b:.1f} PB"


def rate(state, key, value, now):
    """Per-second rate of `value` since the previous tick for this key."""
    prev = state["prev"].get(key)
    state["prev"][key] = (value, now)
    if prev is None:
        return 0.0
    pv, pt = prev
    dt = now - pt
    return (value - pv) / dt if dt > 0 else 0.0


# --------------------------------------------------------------------------- #
# Gatherers
# --------------------------------------------------------------------------- #
def _g(d, key, default=None):
    """Fetch key from a redis reply dict whose keys may be str or bytes."""
    if key in d:
        return d[key]
    return d.get(key.encode(), default)


def _decode(v):
    return v.decode() if isinstance(v, (bytes, bytearray)) else v


def gather_redis(r, stream, entries_added=None):
    # The client reads bytes (decode_responses=False) because XINFO STREAM
    # echoes the stream's first/last entries, which contain the binary Avro
    # payload and cannot be UTF-8 decoded.
    d = {"ok": False, "length": 0, "entries_added": 0, "groups": []}
    try:
        d["length"] = r.xlen(stream)
        # XINFO STREAM returns the first and last entry, including the large
        # binary Avro payloads.  Reuse a sampled value between calls so a live
        # monitor does not repeatedly transfer cutouts from Redis.
        if entries_added is None:
            info = r.xinfo_stream(stream)
            entries_added = _g(info, "entries-added") or _g(info, "length") or 0
        d["entries_added"] = entries_added
        try:
            groups = r.xinfo_groups(stream)
        except redis.ResponseError:
            groups = []
        d["groups"] = [
            {
                "name": _decode(_g(g, "name", "?")),
                "consumers": _g(g, "consumers", 0),
                "pending": _g(g, "pending", 0),
                "lag": _g(g, "lag"),
            }
            for g in groups
        ]
        d["ok"] = True
    except Exception as exc:  # noqa: BLE001
        d["error"] = str(exc)
    return d


def _exact_table_count(database, schema, table):
    cur = database.execute_sql(f'SELECT count(*) FROM {schema}."{table}"')
    return cur.fetchone()[0]


def gather_pg(database, schema, exact):
    d = {"ok": False, "counts": OrderedDict((t, 0) for t in TABLES), "mode": "estimate"}
    try:
        if exact:
            for t in TABLES:
                d["counts"][t] = _exact_table_count(database, schema, t)
            d["mode"] = "exact"
        else:
            cur = database.execute_sql(
                "SELECT relname, n_live_tup FROM pg_stat_user_tables "
                "WHERE schemaname = %s",
                (schema,),
            )
            rows = {row[0]: row[1] for row in cur.fetchall()}
            for t in TABLES:
                d["counts"][t] = rows.get(t, 0) or 0
            # The pipeline summary depends on the alert table specifically.
            # Its stats can lag behind inserts even when other tables have
            # already been analyzed, so refresh it exactly when the estimate is 0.
            if d["counts"]["alert"] == 0:
                d["counts"]["alert"] = _exact_table_count(database, schema, "alert")
                if d["counts"]["alert"] > 0:
                    d["mode"] = "fallback-exact-alert"
            # Fresh tables can report zero in pg_stat_user_tables until ANALYZE runs.
            # If every monitored table is zero, switch to exact counts rather than
            # showing a misleading all-zero dashboard.
            if all(d["counts"][t] == 0 for t in TABLES):
                for t in TABLES:
                    d["counts"][t] = _exact_table_count(database, schema, t)
                d["mode"] = "fallback-exact"
        d["ok"] = True
    except Exception as exc:  # noqa: BLE001
        d["error"] = str(exc)
    return d


def gather_cutouts(cutout_dir, with_size, scan_limit=100_000):
    d = {"dir": cutout_dir, "objects": 0, "bytes": None,
         "objects_truncated": False, "exists": True}
    try:
        with os.scandir(cutout_dir) as it:
            for entry in it:
                if not entry.is_dir():
                    continue
                d["objects"] += 1
                if scan_limit and d["objects"] >= scan_limit:
                    d["objects_truncated"] = True
                    break
    except FileNotFoundError:
        d["exists"] = False
    if with_size and d["exists"]:
        total = 0
        for root, _dirs, files in os.walk(cutout_dir):
            for f in files:
                try:
                    total += os.path.getsize(os.path.join(root, f))
                except OSError:
                    pass
        d["bytes"] = total
    return d


def gather_metrics(r):
    try:
        plugin_prefix = f"{metrics.ENRICHER_METRICS_KEY}:plugin:"
        plugin_metrics = {}
        for raw_key in r.scan_iter(match=f"{plugin_prefix}*"):
            key = _decode(raw_key)
            plugin_metrics[key[len(plugin_prefix):]] = metrics.load_hash(r, key)
        return {
            "ok": True,
            "enricher": metrics.load_hash(r, metrics.ENRICHER_METRICS_KEY),
            "enricher_plugins": plugin_metrics,
            "worker": metrics.load_hash(r, metrics.INGEST_METRICS_KEY),
            "speaker": metrics.load_hash(r, metrics.SPEAKER_METRICS_KEY),
        }
    except Exception as exc:  # noqa: BLE001
        return {
            "ok": False, "error": str(exc), "enricher": {}, "enricher_plugins": {},
            "worker": {}, "speaker": {},
        }


def gather_producer(r, id_counter_key="rapid:producer:next_dia_source_id",
                    roman_cursor_key="rapid:producer:roman_cursor"):
    """Read the producer's durable ID and Roman dataset cursors."""
    d = {"ok": False, "id_counter_key": id_counter_key,
         "roman_cursor_key": roman_cursor_key}
    try:
        counter = r.get(id_counter_key)
        cursor = r.get(roman_cursor_key)
        d["next_dia_source_id"] = int(counter) + 1 if counter is not None else None
        d["roman_cursor"] = int(cursor) if cursor is not None else None
        d["source"] = os.environ.get("PRODUCER_SOURCE", "roman")
        d["ok"] = True
    except Exception as exc:  # noqa: BLE001
        d["error"] = str(exc)
    return d


# --------------------------------------------------------------------------- #
# Rendering
# --------------------------------------------------------------------------- #
def status_dot(ok):
    return Text("● up", style="bold green") if ok else Text("● down", style="bold red")


def number(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def uptime_since(value, now):
    """Format a component's current-process uptime from its metric timestamp."""
    if not value:
        return None
    try:
        started = datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None
    return f"up {max(0, now - started):.0f}s"


def render(state, raw_rd, ingest_rd, delivery_rd, pg, ct, metric_data, producer, cfg, now):
    elapsed = max(1e-9, now - state["start"])

    produced = raw_rd.get("entries_added", 0)
    ingested = pg["counts"].get("alert", 0)
    prod_rate = rate(state, "produced", produced, now)
    ing_rate = rate(state, "ingested", ingested, now)

    if state["start_ingested"] is None:
        state["start_ingested"] = ingested
    if ing_rate > state["peak_ingest"]:
        state["peak_ingest"] = ing_rate
    avg_ingest = (ingested - state["start_ingested"]) / elapsed
    pending_total = sum(g.get("pending", 0) for g in ingest_rd.get("groups", []))
    delivery_pending = sum(g.get("pending", 0) for g in delivery_rd.get("groups", []))
    lag_values = [g.get("lag") for g in ingest_rd.get("groups", []) if g.get("lag") is not None]
    live_lag = max(lag_values) if lag_values else 0
    deficit = max(0, produced - ingested)

    # ---- Pipeline summary -------------------------------------------------- #
    pipe = Table(box=box.SIMPLE_HEAVY, expand=True, show_edge=False)
    pipe.add_column("metric", style="dim")
    pipe.add_column("value", justify="right", style="bold")
    pipe.add_row("produced total", human(produced))
    pipe.add_row("produced /s", f"[cyan]{prod_rate:,.1f}[/]")
    pipe.add_row("ingested total", human(ingested))
    pipe.add_row("ingested /s", f"[green]{ing_rate:,.1f}[/]")
    pipe.add_row("peak ingest /s", f"{state['peak_ingest']:,.1f}")
    pipe.add_row("avg ingest /s", f"{avg_ingest:,.1f}")
    lag_style = "green" if live_lag == 0 else ("yellow" if live_lag < 1000 else "red")
    deficit_style = "green" if deficit == 0 else ("yellow" if deficit < 1000 else "red")
    pipe.add_row("redis lag", f"[{lag_style}]{human(live_lag)}[/]")
    pipe.add_row("unacked (pending)", human(pending_total))
    pipe.add_row("delivery pending", human(delivery_pending))
    pipe.add_row("lifetime deficit", f"[{deficit_style}]{human(deficit)}[/]")
    if producer.get("ok"):
        source = producer.get("source", "unknown")
        next_id = producer.get("next_dia_source_id")
        cursor = producer.get("roman_cursor")
        pipe.add_row("producer source", str(source))
        pipe.add_row("next diaSourceId", str(next_id) if next_id is not None else "-")
        if cursor is not None:
            pipe.add_row("Roman cursor", human(cursor))

    # ---- Redis ------------------------------------------------------------- #
    rtab = Table(box=box.SIMPLE, expand=True)
    rtab.add_column("group", style="cyan")
    rtab.add_column("consumers", justify="right")
    rtab.add_column("pending", justify="right")
    rtab.add_column("lag", justify="right")
    if ingest_rd["ok"]:
        if ingest_rd["groups"]:
            for g in ingest_rd["groups"]:
                lag = g.get("lag")
                rtab.add_row(
                    str(g.get("name", "?")),
                    str(g.get("consumers", 0)),
                    human(g.get("pending", 0)),
                    human(lag) if lag is not None else "-",
                )
        else:
            rtab.add_row("[dim]no consumer groups yet[/]", "", "", "")
        rsub = Text(
            f"stream={cfg['ingest_stream']}   length={human(ingest_rd['length'])}   "
            f"entries_added={human(ingest_rd['entries_added'])}\n"
            f"delivery={cfg['delivery_stream']}   length={human(delivery_rd['length'])}   "
            f"pending={human(delivery_pending)}",
            style="dim",
        )
    else:
        rsub = Text(ingest_rd.get("error", "unavailable"), style="red")
    redis_panel = Panel(
        Group(rsub, rtab),
        title=Text.assemble("Redis  ", status_dot(ingest_rd["ok"])),
        border_style="cyan",
        box=box.ROUNDED,
    )

    # ---- Postgres ---------------------------------------------------------- #
    ptab = Table(box=box.SIMPLE, expand=True)
    ptab.add_column("table", style="magenta")
    ptab.add_column("rows", justify="right")
    ptab.add_column("/s", justify="right")
    if pg["ok"]:
        for t in TABLES:
            c = pg["counts"][t]
            rt = rate(state, f"pg:{t}", c, now)
            rt_txt = f"[green]{rt:,.0f}[/]" if rt else "[dim]0[/]"
            ptab.add_row(t, human(c), rt_txt)
        psub = Text(
            f"schema={cfg['schema']}   mode={pg.get('mode', 'estimate')}",
            style="dim",
        )
    else:
        psub = Text(pg.get("error", "unavailable"), style="red")
    pg_panel = Panel(
        Group(psub, ptab),
        title=Text.assemble("Postgres  ", status_dot(pg["ok"])),
        border_style="magenta",
        box=box.ROUNDED,
    )

    # ---- Cutouts ----------------------------------------------------------- #
    ctab = Table(box=box.SIMPLE, expand=True, show_header=False)
    ctab.add_column("k", style="dim")
    ctab.add_column("v", justify="right", style="bold")
    ctab.add_row("directory", ct["dir"])
    ctab.add_row("object dirs", human(ct["objects"]))
    if ct.get("objects_truncated"):
        ctab.add_row("count", "[dim]sample capped[/]")
    if ct["bytes"] is not None:
        ctab.add_row("total size", human_bytes(ct["bytes"]))
    else:
        ctab.add_row("total size", "[dim]run with --disk[/]")
    cut_ok = ct["exists"]
    cut_panel = Panel(
        ctab,
        title=Text.assemble("Cutouts  ", status_dot(cut_ok)),
        border_style="yellow",
        box=box.ROUNDED,
    )

    mtab = Table(box=box.SIMPLE, expand=True)
    mtab.add_column("component", style="cyan")
    mtab.add_column("seen", justify="right")
    mtab.add_column("completed", justify="right")
    mtab.add_column("failed", justify="right")
    mtab.add_column("detail", justify="right")
    if metric_data["ok"]:
        for name, data in (
            ("enricher", metric_data["enricher"]),
            ("worker", metric_data["worker"]),
            ("speaker", metric_data["speaker"]),
        ):
            failed = (
                int(data.get("decode_failed", 0))
                + int(data.get("plugin_failed", 0))
                + int(data.get("publish_failed", 0))
                + int(data.get("message_failed", 0))
                + int(data.get("batch_insert_failed", 0))
                + int(data.get("message_insert_failed", 0))
            )
            detail = []
            if data.get("decode_failed"):
                detail.append(f"decode={data['decode_failed']}")
            if data.get("plugin_failed"):
                detail.append(f"plugin={data['plugin_failed']}")
            if data.get("publish_failed"):
                detail.append(f"publish={data['publish_failed']}")
            if data.get("batch_insert_failed"):
                detail.append(f"batch={data['batch_insert_failed']}")
            if data.get("message_insert_failed"):
                detail.append(f"row={data['message_insert_failed']}")
            if data.get("message_failed"):
                detail.append(f"other={data['message_failed']}")
            if data.get("publish_attempted"):
                detail.append(f"attempted={data['publish_attempted']}")
            if data.get("published_batches"):
                detail.append(f"batches={data['published_batches']}")
            if name == "speaker":
                detail.append(f"enabled={data.get('enabled', 'false')}")
            uptime = uptime_since(data.get("started_at"), now)
            if uptime:
                detail.append(uptime)
            mtab.add_row(
                name,
                human(int(data.get("messages_seen", 0))),
                human(int(data.get("published_messages", data.get("acked_messages", 0)))),
                human(failed),
                ", ".join(detail) if detail else "-",
            )
        msub = Text(
            "redis hashes: "
            f"{metrics.ENRICHER_METRICS_KEY}, {metrics.INGEST_METRICS_KEY}, "
            f"{metrics.SPEAKER_METRICS_KEY}",
            style="dim",
        )
    else:
        mtab.add_row("[red]metrics unavailable[/]", "", "", "", "")
        msub = Text(metric_data.get("error", "unavailable"), style="red")
    metrics_panel = Panel(
        Group(msub, mtab),
        title=Text.assemble("Metrics  ", status_dot(metric_data["ok"])),
        border_style="blue",
        box=box.ROUNDED,
    )

    # ---- Enricher latency ------------------------------------------------- #
    etab = Table(box=box.SIMPLE, expand=True)
    etab.add_column("enricher", style="cyan")
    etab.add_column("messages", justify="right")
    etab.add_column("batches", justify="right")
    etab.add_column("avg/batch", justify="right")
    etab.add_column("declared", justify="right")
    etab.add_column("last", justify="right")
    if metric_data["ok"]:
        plugin_data = metric_data.get("enricher_plugins", {})
        if plugin_data:
            for name, data in sorted(plugin_data.items()):
                batches = number(data.get("batches"))
                average = number(data.get("elapsed_ms_total")) / batches if batches else 0.0
                declared = data.get("configured_delay_ms")
                etab.add_row(
                    name,
                    human(number(data.get("messages"))),
                    human(batches),
                    f"{average:.1f} ms",
                    f"{number(declared):.1f} ms" if declared is not None else "remote",
                    f"{number(data.get('last_elapsed_ms')):.1f} ms / "
                    f"{int(number(data.get('last_batch_size')))}",
                )
        else:
            etab.add_row("[dim]awaiting first enrichment batch[/]", "", "", "", "", "")
        esub = Text(
            "Late model stages keep raw messages pending; worker and speaker receive an "
            "alert only after every configured enrichment stage completes.",
            style="dim",
        )
    else:
        etab.add_row("[red]metrics unavailable[/]", "", "", "", "", "")
        esub = Text(metric_data.get("error", "unavailable"), style="red")
    enricher_panel = Panel(
        Group(esub, etab),
        title="Enricher latency and batches",
        border_style="yellow",
        box=box.ROUNDED,
    )

    header = Panel(
        Text.assemble(
            ("arandu ", "bold white"),
            ("· pipeline monitor", "dim"),
            ("      elapsed ", "dim"),
            (f"{elapsed:,.0f}s", "bold"),
        ),
        box=box.HEAVY,
        border_style="white",
    )

    body = Table.grid(expand=True, padding=(0, 1))
    body.add_column(ratio=1)
    body.add_column(ratio=1)
    body.add_row(
        Panel(pipe, title="Pipeline", border_style="green", box=box.ROUNDED),
        redis_panel,
    )
    body.add_row(pg_panel, metrics_panel)
    body.add_row(cut_panel, enricher_panel)
    return Group(header, body)


# --------------------------------------------------------------------------- #
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument(
        "--stream-info-interval", type=float, default=300.0,
        help="Seconds between expensive Redis stream metadata reads (default: 300)",
    )
    parser.add_argument("--once", action="store_true", help="Print one snapshot and exit")
    parser.add_argument("--exact", action="store_true", help="Exact count(*) instead of estimate")
    parser.add_argument("--disk", action="store_true", help="Walk cutout dir for total size")
    parser.add_argument(
        "--cutout-scan-limit", type=int, default=100_000,
        help="Maximum cutout directories to count per refresh (0 means unlimited)",
    )
    parser.add_argument("--schema", default=db.SCHEMA)
    parser.add_argument("--raw-stream", default=db.REDIS_RAW_STREAM)
    parser.add_argument("--ingest-stream", default=db.REDIS_ENRICHED_STREAM)
    parser.add_argument("--delivery-stream", default=db.REDIS_DELIVERY_STREAM)
    parser.add_argument("--cutout-dir", default=db.CUTOUT_DIR)
    parser.add_argument(
        "--history-file",
        help="Append monitor snapshots as JSON Lines (for example data/monitor-history.jsonl)",
    )
    parser.add_argument(
        "--history-interval", type=float, default=60.0,
        help="Seconds between saved snapshots (default: 60)",
    )
    args = parser.parse_args()

    cfg = {
        "schema": args.schema,
        "raw_stream": args.raw_stream,
        "ingest_stream": args.ingest_stream,
        "delivery_stream": args.delivery_stream,
        "exact": args.exact,
    }
    console = Console()

    r = redis.Redis(**db.REDIS, decode_responses=False)
    database = db.database

    state = {"start": time.time(), "prev": {}, "peak_ingest": 0.0, "start_ingested": None}

    if args.history_interval <= 0 or args.stream_info_interval <= 0:
        parser.error("--history-interval and --stream-info-interval must be positive")
    if args.cutout_scan_limit < 0:
        parser.error("--cutout-scan-limit must be >= 0")

    def save_history(now, raw_rd, ingest_rd, delivery_rd, pg, ct, metric_data, producer):
        if not args.history_file:
            return
        parent = os.path.dirname(args.history_file)
        if parent:
            os.makedirs(parent, exist_ok=True)
        record = {
            "timestamp": datetime.fromtimestamp(now, timezone.utc).isoformat(),
            "monitor_uptime_seconds": round(now - state["start"], 3),
            "raw_stream": raw_rd,
            "ingest_stream": ingest_rd,
            "delivery_stream": delivery_rd,
            "postgres": pg,
            "cutouts": ct,
            "metrics": metric_data,
            "producer": producer,
        }
        with open(args.history_file, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, default=str, separators=(",", ":")) + "\n")

    def snapshot():
        now = time.time()
        refresh_stream_info = now >= snapshot.next_stream_info_at
        raw_rd = gather_redis(
            r, args.raw_stream,
            None if refresh_stream_info else snapshot.entries_added.get(args.raw_stream),
        )
        ingest_rd = gather_redis(
            r, args.ingest_stream,
            None if refresh_stream_info else snapshot.entries_added.get(args.ingest_stream),
        )
        delivery_rd = gather_redis(
            r, args.delivery_stream,
            None if refresh_stream_info else snapshot.entries_added.get(args.delivery_stream),
        )
        snapshot.entries_added[args.raw_stream] = raw_rd["entries_added"]
        snapshot.entries_added[args.ingest_stream] = ingest_rd["entries_added"]
        snapshot.entries_added[args.delivery_stream] = delivery_rd["entries_added"]
        if refresh_stream_info:
            snapshot.next_stream_info_at = now + args.stream_info_interval
        pg = gather_pg(database, args.schema, args.exact)
        ct = gather_cutouts(args.cutout_dir, args.disk, args.cutout_scan_limit)
        metric_data = gather_metrics(r)
        producer = gather_producer(r)
        if now >= snapshot.next_history_at:
            save_history(now, raw_rd, ingest_rd, delivery_rd, pg, ct, metric_data, producer)
            snapshot.next_history_at = now + args.history_interval
        return render(state, raw_rd, ingest_rd, delivery_rd, pg, ct, metric_data, producer, cfg, now)

    snapshot.next_history_at = 0
    snapshot.next_stream_info_at = 0
    snapshot.entries_added = {}

    if args.once:
        console.print(snapshot())
        return

    try:
        with Live(snapshot(), console=console, screen=True, refresh_per_second=4) as live:
            while True:
                time.sleep(args.interval)
                live.update(snapshot())
    except KeyboardInterrupt:
        pass
    finally:
        if not database.is_closed():
            database.close()


if __name__ == "__main__":
    main()
