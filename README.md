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

  # 3. Start Redis + nginx
  docker compose up -d redis nginx

  # 4. Produce raw alerts
  python3 -m arandu.producer --rate 5

  # 5. Start one or more enrichers
  python3 -m arandu.enricher
  python3 -m arandu.enricher --consumer enricher-2

  # 6. Ingest enriched alerts into Postgres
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

Scale enrichers horizontally:
  docker compose up -d --scale enricher=3 enricher

Run the monitor attached to your terminal:
  docker compose run --rm monitor
