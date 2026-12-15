# Community enricher guide

An enricher is a small Python model adapter that receives one RAPID alert,
optionally looks up its history, and returns a prediction. The worker stores
the prediction beside the alert; contributors do not need to change the
Postgres schema for normal model outputs.

## Before you start

An enricher is imported and executed inside the `arandu.enricher` process. It
therefore has the same process privileges as that service, including access to
the configured Redis and Postgres connections. Do not run unreviewed community
code against production credentials. Give contributors an isolated
development environment, a least-privilege read-only database account, and
synthetic or approved data. Never put credentials in a plugin, notebook, test,
or Git history.

For a dependency-free local smoke test, copy the standalone example and run:

```bash
cd examples/community_enricher
python3 run.py
```

The platform team can provide a runtime image and a pipeline network when the
model is ready for integration. Contributors only need to provide the model
folder and its Dockerfile; deployment wiring stays with the platform team.

## Plugin contract

Create a module under `arandu/enrichers/` (or install a package containing the
module) and export `enrich_alert`:

For a copyable, dependency-free starting point, see the
[standalone example](../examples/community_enricher/README.md).

```python
from arandu.enrichment import EnrichmentResult

ENRICHER_NAME = "my-model"
ENRICHER_VERSION = "0.1.0"


def enrich_alert(alert, context):
    source = alert["diaSource"]
    snr = float(source.get("snr") or 0.0)
    return EnrichmentResult(
        alert=alert,
        value={"label": "candidate", "score": min(snr / 20.0, 1.0)},
        additionals={"model_input_version": "v1"},
    )
```

The worker accepts synchronous or asynchronous functions with either
`enrich_alert(alert)` or `enrich_alert(alert, context)`. Return an
`EnrichmentResult` with:

- `alert`: the complete alert dictionary. Treat it as read-only unless there is
  a specific reason to add a field; do not remove required Avro fields.
- `value`: the model prediction. It must be JSON-serializable.
- `additionals`: optional JSON-serializable features, diagnostics, or provenance.

`value` and `additionals` are stored as JSONB in `arandu.enrichment`, together
with `ENRICHER_NAME` and `ENRICHER_VERSION`. Use a new version when changing
the model, preprocessing, or output meaning. Keep predictions deterministic
and idempotent: an interrupted batch may be retried.

For deployment, the platform team selects the plugin import path and configures
the worker. Plugins run in order in the fast pipeline, or in their own
consumer group when deployed as an independent slow model.

## Alert data

The top-level alert normally contains:

- `diaSourceId`: stable detection ID.
- `diaSource`: current photometry, coordinates, quality flags, shape and
  detector metadata. Common model inputs include `ra`, `dec`, `band`, `psfFlux`,
  `psfFluxErr`, `snr`, `extendedness`, `flags`, and `midpointMjdTai`.
- `diaObject`: object-level identity and per-filter aggregate features, when
  present.
- `prvDiaSources`: previous detections embedded in the packet, when present.
- `cutoutDifference`, `cutoutScience`, and `cutoutTemplate`: FITS bytes in the
  live alert, when the producer supplied them.

The complete field definitions are in [the RAPID schema and table reference](reference.md).
Handle missing and `None` values; not every alert has every optional field.

## History and cutouts

If the plugin accepts `context`, use `EnrichmentContext` rather than opening
ad-hoc database connections:

```python
def enrich_alert(alert, context):
    source = alert["diaSource"]
    history = context.get_selected_history(alert, limit=50)
    current = context.get_dia_source(source["diaSourceId"])
    alert_row = context.get_alert_row(source["diaSourceId"])
    return EnrichmentResult(
        alert=alert,
        value={"previous_detections": len(history)},
        additionals={"current_db_row_present": current is not None,
                     "cutouts_row_present": alert_row is not None},
    )
```

Available context methods include:

- `get_payload_history(alert)`: the packet's `prvDiaSources` only.
- `get_selected_history(alert, limit=None, newest_first=True)`: history from
  the configured source.
- `get_object_history(dia_object_id, limit=None, before_mjd=None, ...)` and
  `count_object_history(...)`: Postgres history for one object.
- `get_dia_source(dia_source_id)`: one stored detection.
- `get_alert_row(dia_source_id)`: the stored alert row, including cutout URL
  fields.

The worker's `--history-mode` is `db` by default in the CLI and can be
`payload`, `db`, or `both`. `both` merges rows by `diaSourceId`. Database
history excludes detections newer than the current alert's
`midpointMjdTai`; a new object can have no history. `--history-limit` defaults
to 50. Operators can use `--disable-db-history` to allow payload history only.

Cutout bytes are available directly on the current alert. After ingestion,
the worker writes them as:

```text
<CUTOUT_DIR>/<diaSourceId>/{difference,science,template}.fits
```

The corresponding URLs are stored in `arandu.alert` and returned by
`get_alert_row`. Historical detections returned by `get_object_history` are
photometry rows, not FITS bytes; call `get_alert_row` for a specific historical
`diaSourceId`, then use its cutout URL if that alert's cutouts were saved.

## Batching and model servers

The worker reads up to `--batch` alerts at a time; the default is 50. A plugin
can implement the optional batch API:

```python
async def enrich_alert_batch(alerts, context):
    predictions = model.predict([make_features(alert, context) for alert in alerts])
    return [
        EnrichmentResult(alert=alert, value=prediction)
        for alert, prediction in zip(alerts, predictions, strict=True)
    ]
```

When `enrich_alert_batch` exists, the worker calls it once per micro-batch and
requires exactly one result per input, in the same order. This is the preferred
interface for GPU inference or HTTP model servers because connection and model
latency can be amortized across the batch.

Without the batch API, the worker calls `enrich_alert` once per alert. Async
calls may run concurrently; synchronous calls run in the worker process.
Batch size is a throughput/latency/memory trade-off: increase it for efficient
model serving, reduce it when inputs are large or inference latency matters.
The slow-model services use their own batch settings, such as
`SLOW_CLASSIFIER_BATCH` and `SLOW_LIGHTCURVE_BATCH`.

Do not mutate or reorder the input list. Do not return fewer or more results.
If one prediction fails, fail the batch clearly; the message remains pending
for retry rather than being acknowledged as successful.

## Checklist before submitting

- Test with missing optional fields and an object with zero history.
- Test both a single-alert call and the batch API, if implemented.
- Keep outputs JSON-serializable and bounded in size.
- Declare and bump `ENRICHER_VERSION` when behavior changes.
- Do not log alert payloads, FITS bytes, credentials, or database connection
  strings.
- Add unit tests under `tests/` and run `python3 -m unittest discover`.
