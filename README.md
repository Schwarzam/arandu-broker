# arandu

For setup, operations, asynchronous enrichment, model scaling, and AI-Scope
Kafka delivery, use the concise [operating guide](docs.md).

Arandu is a Redis-stream alert broker with community enrichers, Postgres
ingestion, and optional AI-scope delivery. All operations below use Docker
Compose.

## Start the pipeline

Create `.env` from [`.env.example`](/home/schwarz/arandu/.env.example:1), set
the Postgres and optional AI-scope values, then build and initialize the
database schema once:

```bash
docker compose build
docker compose run --rm db-init
docker compose up -d redis producer enricher worker speaker

AI_SCOPE_KAFKA_NETWORK=data_portal_app-network \
  docker compose -f docker-compose.yml -f docker-compose.kafka.yml \
  up -d redis producer enricher worker speaker


docker compose run --rm --no-deps enricher \
    python3 scripts/sync_categories.py --dry-run

docker compose run --rm --no-deps enricher \
    python3 scripts/sync_categories.py --prune --dry-run
```

Migrations
docker compose run --rm db-init \
    python3 scripts/run_migration.py migrations/20261026_enrichment_identity.sql

Follow service logs or open the dashboard:

```bash
docker compose logs -f enricher worker speaker
docker compose run --rm monitor

docker compose run --rm monitor python3 -m arandu.monitor --once

# to remove old monitor containers, if any
docker ps -aq --filter "name=arandu-monitor-run-" | xargs -r docker rm -f
```

The configured default enrichment pipeline is read from `ENRICHER_PLUGINS` in
`.env` (a comma-separated list of Python module paths). The default is:

```dotenv
ENRICHER_PLUGINS=arandu.enrichers.detection_quality,arandu.enrichers.simple_classifier,arandu.enrichers.lightcurve_summary
```

## Add or change enrichers safely

Contributor instructions are in the [community enricher guide](docs/community-enrichers.md).
It covers the plugin contract, alert and history access, FITS cutouts, model
versioning, and micro-batching.

## Asynchronous slow enrichment

Set fast plugins in `ENRICHER_PLUGINS` and independent slow-model targets in
`SLOW_ENRICHMENT_TARGETS`. With `SLOW_ENRICHMENT_ENABLED=true`, the normal
enricher publishes its fast result to the database/delivery path and also puts
the alert on a slow-work stream. `slow-fanout` copies every alert to every
model-specific stream; each model service publishes late results independently.
`enrichment-result-worker` upserts them by a stable result key and emits an
`enrichment_update` delivery event.

```dotenv
SLOW_ENRICHMENT_ENABLED=true
ENRICHER_PLUGINS=arandu.enrichers.detection_quality
SLOW_ENRICHMENT_TARGETS={"classifier":"arandu.enrichers.simple_classifier","lightcurve":"arandu.enrichers.lightcurve_summary"}
```

Start fan-out, one worker per model, and the result worker with:

```bash
docker compose --profile async-enrichment up -d \
  slow-fanout slow-classifier slow-lightcurve enrichment-result-worker
```

Before enabling the result worker against an existing database, apply the
identity migration. It adds a retry key for late results without altering
historical append-only enrichment rows:

```bash
docker compose run --rm db-init \
  python3 scripts/run_migration.py migrations/20261026_enrichment_identity.sql
```

Slow plugins must treat their returned `alert` as read-only: the primary alert
was already ingested by the fast path. Only their structured enrichment result
is persisted and delivered late.

Check the branch after producing alerts:

```bash
docker compose run --rm db-init python3 scripts/check_async_enrichment.py
```

Healthy steady state has low/zero lag and pending counts on `slow_work` and
each `slow_target_*` stream, plus `late_results`, and a growing `late_enrichments` count with non-null
`result_key` values. The initial delivery has `payload.arandu.delivery_kind`
`triage`; the later one has `enrichment_update` and carries the slow model
outputs in `payload.enrichments`.

You can change `ENRICHER_PLUGINS` while alerts continue arriving. Do **not**
stop, recreate, or run `down` on Redis: this Compose configuration deliberately
disables Redis persistence, so a Redis restart discards in-memory stream
entries.

1. Edit `ENRICHER_PLUGINS` in `.env`. If plugin code changed, build the
   enricher image without stopping the running container:

   ```bash
   docker compose build enricher
   ```

2. Gracefully stop only enrichers, allowing the in-flight batch to publish and
   ACK. New alerts remain safely queued in the running Redis container:

   ```bash
   docker compose stop -t 120 enricher
   ```

3. Start the replacement without touching its dependencies:

   ```bash
   docker compose up -d --no-deps --force-recreate enricher
   ```

4. Confirm the raw-stream pending count returns to zero and watch model timing:

   ```bash

```

The monitor saves one JSON snapshot per minute to `data/monitor-history.jsonl`.
Each line includes the displayed Redis, Postgres, cutout, and worker metrics,
plus the monitor uptime. It samples expensive Redis stream metadata every five
minutes; use `--history-interval` or `--stream-info-interval` to change that.

## Delivery recovery

Set `ARANDU_RUN_ID` for a benchmark or observing run to preserve that identity,
the stable alert ID, schema key, and stage timestamps inside the AI-Scope
alert's `payload.arandu` object. AI-Scope forwards this JSON payload to its
Kafka category topic unchanged.

Database ingestion and external AI-Scope delivery use separate Redis consumer
groups. The worker commits the alert to Postgres, copies it to
`rapid:alerts:delivery`, then ACKs the ingestion stream. If AI-Scope is down,
only the delivery queue grows; ingestion continues normally. The `speaker`
service retries pending delivery messages after `SPEAKER_MIN_IDLE_MS` (60 s by
default). A rejected `401` triggers one immediate ADSS re-login and retry.

After deploying this version, existing pending entries in `db_ingest` are
automatically copied into the delivery queue and ACKed as the worker reclaims
them. Final delivery is at-least-once; AI-Scope must de-duplicate on the stable
`alert_id` field.

Use a stop timeout longer than the slowest real model batch. If a container is
forced down before it finishes, Redis does not lose the alert: it remains a
pending consumer-group message and is reclaimed after `--min-idle-ms` (60 s by
default). Do not delete Redis streams or consumer groups during this process.

### Direct AI-Scope Kafka delivery

The default `SPEAKER_TRANSPORT=http` posts to the AI-Scope API, which publishes
to Kafka. Trusted deployments can avoid that API hop by setting
`SPEAKER_TRANSPORT=kafka`; the speaker then publishes the same `AlertIngest`
JSON contract directly to `alerts.category.<category>` and ACKs its Redis
message only after Kafka confirms delivery.

Arandu intentionally does not start another Kafka broker. Attach only the
speaker to the existing AI-Scope Kafka Docker network and use the overlay:

```bash
export AI_SCOPE_KAFKA_NETWORK=data_portal_app-network
docker compose -f docker-compose.yml -f docker-compose.kafka.yml up -d speaker
```

Set `KAFKA_BOOTSTRAP_SERVERS`, and configure TLS/SASL and Kafka ACLs when the
broker is not a trusted local development service. The Arandu credential should
only have write permission for `alerts.category.*`. Direct delivery bypasses
the AI-Scope API's role and category validation, so category provisioning stays
an administrator/API operation.

Scale only after the replacement is healthy:

```bash
docker compose up -d --no-deps --scale enricher=3 enricher
docker compose up -d --scale worker=3 worker
```

## AI-scope categories and routing

Synchronize every category referenced by `SPEAKER_CATEGORY` and
`SPEAKER_TOPIC_RULES` as an AI-Scope administrator:

```bash
docker compose run --rm --no-deps enricher python3 scripts/sync_categories.py
```

The command is idempotent: it creates missing categories but never deletes or
modifies existing ones by default. Add `--prune` to remove categories no longer
in the routing policy, but only when their description is the managed marker;
preview that destructive operation first:

```bash
docker compose run --rm --no-deps enricher \
  python3 scripts/sync_categories.py --prune --dry-run
```

It uses
`SPEAKER_TOKEN`, or logs in with `SPEAKER_USERNAME` and `SPEAKER_PASSWORD`.
This must run before direct Kafka delivery because direct producers bypass the
AI-Scope API's category validation.

Then set the default category and admin-owned routing policy in `.env`:

```dotenv
SPEAKER_ENABLED=true
SPEAKER_CATEGORY=all
SPEAKER_TOPIC_RULES={"simple-transient-classifier":{"high_confidence_transient":"rapid-high-confidence"}}
```

Recreate only the worker to load changed speaker configuration:

```bash
docker compose up -d --no-deps --force-recreate worker
```

## Maintenance and synthetic data

```bash
# q3c index maintenance
docker compose run --rm db-init python3 scripts/manage_q3c_indexes.py status
docker compose run --rm db-init python3 scripts/manage_q3c_indexes.py create

# Synthetic historical data; add --no-cutouts for metadata only
docker compose run --rm --no-deps producer python3 scripts/seed_fake_data.py --days 30 --alerts-per-day 24
```






Example

• Example: route high-confidence classifier results to a new rapid-high-confidence category.

  1. Create the category interactively:

  docker compose run --rm --no-deps enricher python3 manage_category.py

  Choose c, then enter:

  Name: rapid-high-confidence
  Description: High-confidence transient candidates from RAPID

  2. In .env, set:

  SPEAKER_ENABLED=true
  SPEAKER_CATEGORY=all
  SPEAKER_TOPIC_RULES={"simple-transient-classifier":{"high_confidence_transient":"rapid-high-confidence"}}

  3. Reload only the worker—the enricher does not need a restart for this routing change:

  docker compose up -d --no-deps --force-recreate worker

  4. Confirm it is running:

  docker compose logs -f worker
docker compose run --rm monitor python3 -m arandu.monitor --once

  Other useful mappings:

  # Every classifier result not explicitly listed:
  SPEAKER_TOPIC_RULES={"simple-transient-classifier":{"*":"rapid-candidates"}}

  # Low-confidence candidates:
  SPEAKER_TOPIC_RULES={"simple-transient-classifier":{"low_confidence_candidate":"rapid-review"}}

  # Detection-quality results:
  SPEAKER_TOPIC_RULES={"detection-quality":{"usable":"rapid-usable","review":"rapid-review","reject":"rapid-rejected"}}

  Create every referenced category first. An alert can be sent to multiple categories by mapping multiple enrichers; use a JSON list for one result:

  SPEAKER_TOPIC_RULES={"simple-transient-classifier":{"high_confidence_transient":["rapid-high-confidence","rapid-followup"]}}
