# arandu
THE broker


# 1. Install Python deps (peewee, psycopg2-binary, redis, fastavro, rich, etc.)
  pip install -r requirements.txt

  # 2. Start Redis + nginx containers
  docker compose up -d

  # 3. Create the arandu schema, q3c extension, tables and indexes
  python models.py

  # 4. Start the ingest worker (consumes Redis -> Postgres)
  python worker.py

  # 5. In another terminal: start the producer (generates alerts into Redis)
  python create_hipoalerts.py --rate 5

  # 6. In another terminal: live dashboard
  python monitor.py