# arandu — reference docs

## `monitor.py` stats

Run `python3 -m arandu.monitor` for a live dashboard. It has four panels.

### Pipeline
End-to-end throughput of producer → raw Redis stream → enricher(s) →
enriched Redis stream → worker → Postgres.

| Stat | Meaning |
|------|---------|
| **produced total** | Total alerts ever added to the raw Redis stream (`XINFO STREAM entries-added`). |
| **produced /s** | Rate alerts are being pushed into Redis, since the last refresh. |
| **ingested total** | Rows in the `alert` table = alerts fully written to Postgres. |
| **ingested /s** | Rate alerts are being written to Postgres, since the last refresh. |
| **peak ingest /s** | Highest ingest rate seen since the monitor started. |
| **avg ingest /s** | Average ingest rate over the whole monitor session. |
| **redis lag** | Current unread backlog on the ingest stream consumed by the DB worker. This is the best live queue-depth signal for Postgres ingest. |
| **unacked (pending)** | Ingest-stream messages delivered to a worker but not yet `XACK`'d (in flight or from a crashed worker). |
| **lifetime deficit** | `produced − ingested`: cumulative historical gap between total raw alerts ever produced and total alerts written to Postgres. This can stay high even when current producer and worker rates match. |
| **producer source** | Producer mode, normally `roman` for RomanTDS alerts. |
| **next diaSourceId** | Next ID reserved by the producer's durable Redis counter. |
| **Roman cursor** | Number of the next Roman truth detection to emit; it survives producer restarts and resets when the dataset is replayed. |

### Redis
Status dot is green when Redis is reachable. This panel tracks the ingest stream
by default (`REDIS_ENRICHED_STREAM`). The sub-line shows `stream`, `length`
(entries not yet trimmed) and `entries_added` (lifetime total). Per consumer group:

| Column | Meaning |
|--------|---------|
| **group** | Consumer-group name (default `db_ingest`). |
| **consumers** | Number of worker processes registered in the group. |
| **pending** | Messages delivered but not yet acknowledged by that group. |
| **lag** | Messages in the stream the group has not yet read at all. |

### Postgres
Status dot green when reachable. Sub-line shows the schema and count mode
(`estimate` = fast `pg_stat_user_tables`, `exact` = `SELECT count(*)` via `--exact`,
`fallback-exact-alert` = automatic exact-count fallback for the `alert` table when
its estimate is stale at zero, `fallback-exact` = automatic exact-count fallback
for all monitored tables when Postgres stats are stale and would otherwise show
false zeros).

| Column | Meaning |
|--------|---------|
| **table** | Table name in the `arandu` schema. |
| **rows** | Number of rows (estimate or exact). |
| **/s** | Insert rate for that table since the last refresh. |

### Cutouts
| Stat | Meaning |
|------|---------|
| **directory** | Where cutout FITS files are written (`CUTOUT_DIR`). |
| **object dirs** | Number of per-alert subdirectories on disk (proxy for how many alerts have cutouts). |
| **total size** | Total bytes of all cutout files (only with `--disk`, since it walks the tree). |

**Flags:** `--interval N` (refresh seconds), `--once` (single snapshot),
`--exact` (exact row counts), `--disk` (compute cutout size),
`--raw-stream NAME` (producer stream, default `rapid:alerts`),
`--ingest-stream NAME` (worker input stream, default `rapid:alerts:enriched`).

---

## Enrichment stage

The enrichment layer sits between the producer and the Postgres ingest worker:

`arandu.producer` → raw Redis stream → `arandu.enricher` → enriched Redis stream → `arandu.worker`

`enricher.py` consumes from the raw stream using a Redis consumer group, decodes
the Avro payload once, calls its ordered plugin pipeline, re-encodes the alert,
writes all structured results to the enriched stream, and only then `XACK`s the
raw message. This means:

- multiple enrichers can run in parallel in the same consumer group
- each raw alert is handled by one enricher instance
- if an enricher crashes before publishing, the message stays pending and can be reclaimed
- if it crashes after publishing but before `XACK`, the raw alert can be replayed, so plugins should remain idempotent

The Redis streams are work queues, not a long-term alert archive. After a
successful downstream handoff, each consumer `XACK`s and then `XDEL`s its
source entry: the enricher removes the raw entry after publishing its enriched
copy, and the database worker removes the enriched entry after its Postgres
transaction commits. Postgres is therefore the durable system of record.

Do not add a second consumer group to either queue without changing this
policy: `XDEL` removes the entry for every group. Use a separate fan-out stream
or a retained stream if another independent consumer needs replay access.

### Plugin contract

A community plugin is a Python module with a callable named `enrich_alert`.

Supported forms:

- `enrich_alert(alert)`
- `enrich_alert(alert, context)`
- `async def enrich_alert(...)` (the worker awaits it)

For model servers that accept micro-batches, it may additionally export
`enrich_alert_batch(alerts, context)`, either synchronous or async. It must
return one result per input alert in the same order. The worker prefers this
method and invokes it once per Redis `--batch`, which lets an HTTP/GPU model pay
its request latency once rather than once per alert. Plugins without it retain
the per-alert contract.

An enricher should return `EnrichmentResult(alert, value, additionals)`. The
alert remains a full dict matching the Avro schema; `value` and `additionals`
are persisted as JSONB with the plugin's declared name and version. This keeps
model outputs flexible without changing the alert schema. Legacy plugins that
return only an alert dict remain supported, but their result is recorded as a
legacy null-valued enrichment.

Available examples are [simple_classifier.py](/home/schwarz/arandu/arandu/enrichers/simple_classifier.py:1),
[detection_quality.py](/home/schwarz/arandu/arandu/enrichers/detection_quality.py:1),
and [lightcurve_summary.py](/home/schwarz/arandu/arandu/enrichers/lightcurve_summary.py:1).

### Multiple models and ordered stages

Use `--plugins` with comma-separated import paths to run every configured model
for every alert, in order. Each plugin receives the alert returned by the
previous one, so later stages may depend on earlier transformations while every
plugin still produces its own `enrichment` row. For example:

```bash
python3 -m arandu.enricher --plugins \
  arandu.enrichers.detection_quality,\
arandu.enrichers.simple_classifier,\
arandu.enrichers.lightcurve_summary
```

The Compose service exposes the same setting as `ENRICHER_PLUGINS`. This is the
low-overhead default: the large alert packet is decoded once and never copied
once per model. Scale identical pipeline workers to parallelize alerts. A
future per-model fan-out is only needed when independent models must be scaled
or scheduled separately.

The bundled demonstration enrichers now simulate model-service latency (20 ms
for detection quality, 50 ms for the classifier, and 80 ms for light-curve
features) and implement the batch interface. These delays are intentionally
small and apply once per micro-batch. Community models should replace them with
their real inference/client latency rather than sleeping artificially.

### Enrichment context

If the plugin accepts a second argument, `enricher.py` passes an
`EnrichmentContext` instance from [enrichment.py](/home/schwarz/arandu/arandu/enrichment.py:1).

That context gives controlled access to Postgres-backed history:

- `context.get_alert_row(dia_source_id)`
- `context.get_dia_source(dia_source_id)`
- `context.get_object_history(dia_object_id, limit=None, before_mjd=None, newest_first=True)`
- `context.count_object_history(dia_object_id, before_mjd=None)`

Control knobs live in the enricher process, not inside each plugin:

- `--history-limit N`: default max rows returned by `get_object_history`
- `--disable-db-history`: blocks all DB history access from plugins
- `--history-mode {payload,db,both}`: choose whether enrichment history comes from the alert payload, Postgres, or a merged view of both

This is the intended path when an enriched alert needs prior detections already
ingested into Postgres. For example, a plugin can fetch all earlier `dia_source`
rows for the same `diaObjectId`, limited to rows with `midpointMjdTai` older
than the current alert.

The example classifier now uses the selected history source through
`context.count_selected_history(alert)`:

- `payload`: count only `prvDiaSources` embedded in the incoming alert
- `db`: count only older `dia_source` rows already stored in Postgres
- `both`: merge DB and payload history, de-duplicated by `diaSourceId`

`--disable-db-history` is only valid together with `--history-mode payload`.

### Adding another plugin

1. Create a new file under `arandu/enrichers/`, for example `arandu/enrichers/my_plugin.py`.
2. Export `enrich_alert(alert)` or `enrich_alert(alert, context)`.
3. Return the full alert dict after modifying only the fields you want to enrich.
4. Run the enricher with `--plugin arandu.enrichers.my_plugin`, or add it at
   the desired position in `--plugins`.

Minimal example:

```python
from arandu.enrichment import EnrichmentResult

ENRICHER_NAME = "my-model"
ENRICHER_VERSION = "1.0.0"


def enrich_alert(alert, context):
    history = context.get_selected_history(alert, limit=20)
    return EnrichmentResult(
        alert=alert,
        value={"class": "candidate"},
        additionals={"history_rows": len(history)},
    )
```

### Routing classifications to AI-scope categories

The worker persists every model result, then the speaker can publish the same
alert to one or more ADSS categories selected from its classifications. Routing
is controlled by the broker administrator, not plugin code. Configure
`SPEAKER_TOPIC_RULES` as JSON, mapping an enricher name to a label-to-category
map:

```bash
export SPEAKER_TOPIC_RULES='{
  "simple-transient-classifier": {
    "high_confidence_transient": "rapid-high-confidence",
    "candidate_transient": "rapid-candidates",
    "*": "rapid-review"
  },
  "detection-quality": {"usable": "rapid-quality"}
}'
```

Each matching category receives its own bulk request; matching no rule retains
the existing `SPEAKER_CATEGORY` default. A single rule may also be a category
string or a list of category strings. This keeps third-party/community model
code from selecting arbitrary external topics.

The installed ADSS client exposes category discovery but not category creation.
Use [`manage_category.py`](/home/schwarz/arandu/manage_category.py:1) as the
administrator tool to list, create, and delete AI-scope categories. It uses
`POST /adss/v1/alerts/categories` to provision a name before enabling a rule.
The broker deliberately does not create categories while processing alerts, so
community model code cannot create arbitrary topics.

### Slow and late enrichers

The monitor's **Enricher latency and batches** panel shows per-model message
count, batch count, measured average and last batch duration, configured demo
delay (when the module exports `SIMULATED_LATENCY_SECONDS`), and last batch
size. This makes both simulated and real remote-model latency visible.

Today enrichment is an ordered completion barrier: a raw Redis message stays
pending until *every* configured stage finishes and the enriched copy is
written. The worker and speaker therefore never receive a partial alert or a
late standalone enrichment; they wait for the complete pipeline result. A slow
or unavailable enricher increases raw-stream pending/lag and prevents the
worker from ACKing that alert downstream. This is safe and retryable, but it is
not independent late-result delivery. Supporting truly late models would need
a separate enrichment-result stream keyed by `diaSourceId`, plus an idempotent
worker/speaker update path.

### Operational notes

- DB-backed history only works for alerts whose earlier detections are already in Postgres.
- A brand-new object may legitimately have zero history rows.
- If you need stronger control, keep all DB history access inside `context` methods rather than opening ad hoc DB queries inside plugins.

---

## Postgres tables (`arandu` schema)

The schema is normalized from the RAPID v01.00 Avro alert. One incoming alert
writes to several tables.

| Table | What it holds |
|-------|---------------|
| **`alert`** | Top-level alert record: `diaSourceId` (PK), `target_name`, the three cutout URLs (`cutoutDifference/Science/Template`, NULL if not saved), and `ingested_at`. One row per alert. |
| **`enrichment`** | Versioned model outputs. Each row has an `enrichment_id`, `dia_source_id`, enricher name/version, JSONB `value` and `additionals`, and `enriched_at`. A DIA source can have any number of enrichments. |
| **`dia_source`** | Individual detection on a difference image — position (`ra`/`dec`), photometry (`psfFlux`, `snr`, …), shape moments, pixel flags, and detector metadata. Holds both the alert's current detection **and** its historical detections (`prvDiaSources`). PK `diaSourceId`. |
| **`dia_object`** | The astronomical object a detection belongs to (`diaObjectId`, PK). Aggregated position and per-band flux summaries (mean/sigma/ndata/min/max for each of the 8 Roman filters F062…F213). |
| **`dia_forced_source`** | Forced-photometry measurements at a `diaObject` position (flux measured whether or not there was a detection). PK `diaForcedSourceId`. Comes from `prvDiaForcedSources`. |
| **`ss_source`** | Solar-system source association for a detection (heliocentric position, phase angle, distances). PK `ssSourceId`, links to `dia_source` via `diaSourceId`. |
| **`mpc_orbits`** | Minor Planet Center orbital elements (`a`, `e`, `incl`, …). PK `id`. |

### How one alert maps to rows
- `alert.diaSource`            → 1 row in `dia_source`
- `alert.prvDiaSources[]`      → N rows in `dia_source` (history)
- `alert.diaObject`            → 1 row in `dia_object` (if present)
- `alert.prvDiaForcedSources[]`→ N rows in `dia_forced_source`
- `alert.ssSource`             → 1 row in `ss_source` (if present)
- `alert.mpc_orbits`           → 1 row in `mpc_orbits` (if present)
- the alert itself + cutouts   → 1 row in `alert`

All inserts are idempotent (`ON CONFLICT DO NOTHING` on the primary key), so
re-processing a redelivered message never duplicates rows.

### Indexes
- `dia_source` / `dia_object`: **q3c** functional index on `q3c_ang2ipix(ra, dec)` for cone/positional searches.
- `dia_source.diaObjectId`, `dia_source.midpointMjdTai`, `dia_forced_source.diaObjectId`, `ss_source.diaSourceId`, `alert.ingested_at`, and `enrichment.dia_source_id`: plain lookup indexes.
- `enrichment.enriched_at` and `enrichment.enricher_name`: indexes for time-window and per-model queries.
