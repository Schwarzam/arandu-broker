# arandu
THE broker

## Layout

- `arandu/`: Python package with the pipeline, models, config, and enrichers
- `docs/`: reference docs and SQL schema snapshot
- `notebooks/`: exploratory notebooks
- `nginx/`: cutout-serving config


# 1. Install Python deps (peewee, psycopg2-binary, redis, fastavro, rich, etc.)
  pip install -r requirements.txt

  # 2. Initialize the arandu schema, q3c extension, tables and indexes
  python3 -m arandu.models

  # Optional: manage q3c indexes separately with online-safe DDL
  python3 scripts/manage_q3c_indexes.py status
  python3 scripts/manage_q3c_indexes.py create
  python3 scripts/manage_q3c_indexes.py reindex
  python3 scripts/manage_q3c_indexes.py analyze

  # 3. Start Redis + nginx
  docker compose up -d redis nginx

  # 4. Produce raw alerts
  python3 -m arandu.producer --rate 5

  # Or bootstrap the database with synthetic alerts distributed through the
  # previous 30 days (no Redis worker needed).  Add --no-cutouts for a faster,
  # metadata-only seed.
  python3 scripts/seed_fake_data.py --days 30 --alerts-per-day 24

  # 5. Start one or more enrichers
  python3 -m arandu.enricher
  python3 -m arandu.enricher --consumer enricher-2

  # 6. Ingest enriched alerts into Postgres (and optionally bulk-publish them)
  python3 -m arandu.worker
  python3 -m arandu.worker --consumer worker-2

  # Enable the final ADSS bulk-publisher stage.  It logs into ADSS using the
  # configured SPEAKER_USERNAME and SPEAKER_PASSWORD, unless SPEAKER_TOKEN is set.
  # It re-authenticates every 7h45m by default; set SPEAKER_LOGIN_REFRESH_SECONDS
  # to use a different safety margin. Messages are ACKed only after both Postgres
  # and ADSS accept them.
  export SPEAKER_ENABLED=true
  export SPEAKER_CATEGORY=all  # must be an existing ADSS category
  # Route model labels to additional, pre-created AI-scope categories.
  export SPEAKER_TOPIC_RULES='{"simple-transient-classifier":{"high_confidence_transient":"rapid-high-confidence"}}'
  # Provision/list those categories as an AI-scope administrator first.
  python3 manage_category.py
  # ADSS listeners outside this machine need a publicly reachable cutout host.
  # Set this before starting the worker so published alerts carry usable URLs.
  export CUTOUT_BASE_URL=https://broker.example.org/cutouts
  python3 -m arandu.worker

  # 7. Live dashboard
  python3 -m arandu.monitor

  # 8. Explore alerts and enrichment interactively
  jupyter notebook notebooks/vis_alert.ipynb


# Compose

Build the image:
  docker compose build

Initialize schema once:
  docker compose run --rm db-init

Run the pipeline:
  docker compose up -d redis nginx producer enricher worker

Then start or recreate the worker:
  docker compose up -d --force-recreate worker

Scale enrichers horizontally:
  docker compose up -d --scale enricher=3 enricher

Scale workers horizontally:
  docker compose up -d --scale worker=3 worker

Run the monitor attached to your terminal:
  docker compose run --rm monitor

# q3c index operations

For production tables that keep receiving inserts, prefer the standalone
maintenance script instead of relying on schema bootstrap:

- `python3 scripts/manage_q3c_indexes.py create`
  Creates missing q3c indexes with `CREATE INDEX CONCURRENTLY`, so writes can keep flowing.
- `python3 scripts/manage_q3c_indexes.py reindex`
  Rebuilds existing q3c indexes with `REINDEX INDEX CONCURRENTLY` when you want to compact bloat.
- `python3 scripts/manage_q3c_indexes.py analyze`
  Refreshes planner statistics after heavy ingest or after a new index build.
- `python3 scripts/manage_q3c_indexes.py --with-forced-source create`
  Also manages the optional q3c index on `dia_forced_source` if you run cone searches there too.

Operational rule of thumb:

- Keep `dia_source` and `dia_object` indexed by default.
- Add `dia_forced_source` only if you actually query it spatially, because every extra index adds insert overhead.
- Let autovacuum handle routine cleanup, and schedule `reindex` only when index bloat becomes visible or query latency drifts.




For fake data:

  python3 scripts/seed_fake_data.py --days 30 --alerts-per-day 24

  For a quick metadata-only seed:

  python3 scripts/seed_fake_data.py --days 30 --alerts-per-day 24 --no-cutouts
