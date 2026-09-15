# arandu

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
docker compose up -d redis nginx producer enricher worker
```

Follow service logs or open the dashboard:

```bash
docker compose logs -f enricher worker
docker compose run --rm monitor
```

The configured default enrichment pipeline is read from `ENRICHER_PLUGINS` in
`.env` (a comma-separated list of Python module paths). The default is:

```dotenv
ENRICHER_PLUGINS=arandu.enrichers.detection_quality,arandu.enrichers.simple_classifier,arandu.enrichers.lightcurve_summary
```

## Add or change enrichers safely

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
   docker compose run --rm monitor --once
   ```

Use a stop timeout longer than the slowest real model batch. If a container is
forced down before it finishes, Redis does not lose the alert: it remains a
pending consumer-group message and is reclaimed after `--min-idle-ms` (60 s by
default). Do not delete Redis streams or consumer groups during this process.

Scale only after the replacement is healthy:

```bash
docker compose up -d --no-deps --scale enricher=3 enricher
docker compose up -d --scale worker=3 worker
```

## AI-scope categories and routing

Provision categories as an AI-scope administrator before configuring routing:

```bash
docker compose run --rm --no-deps enricher python3 manage_category.py
```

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
