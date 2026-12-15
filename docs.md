# Arandu operating guide

For the Roman RAPID Rally alert archive, see
[Replaying Roman RAPID Rally alerts](docs/rapid-rally-replay.md). It documents
the downloaded packet layout, the `rapid.v00_10.alert` schema, and the
producer/consumer changes needed before using those packets as Arandu input.

Arandu accepts survey alerts, performs fast triage, stores alerts in PostgreSQL,
and publishes updates to AI-Scope Kafka.

```text
producer -> fast triage -> PostgreSQL + triage Kafka event
                         -> slow fan-out -> one queue per model
                         -> late result -> PostgreSQL + Kafka update event
```

## 1. Configure

Copy the example file once:

```bash
cp .env.example .env
```

Set PostgreSQL credentials, then use these relevant settings:

```dotenv
SPEAKER_ENABLED=true
SPEAKER_TRANSPORT=kafka
KAFKA_BOOTSTRAP_SERVERS=kafka:9092

SLOW_ENRICHMENT_ENABLED=true
ENRICHER_PLUGINS=arandu.enrichers.detection_quality
SLOW_ENRICHMENT_TARGETS={"classifier":"arandu.enrichers.simple_classifier","lightcurve":"arandu.enrichers.lightcurve_summary"}
SLOW_CLASSIFIER_BATCH=100
SLOW_LIGHTCURVE_BATCH=25

SPEAKER_CATEGORY=all
SPEAKER_TOPIC_RULES={"detection-quality":{"usable":"rapid-triage","review":"rapid-review","reject":"rapid-rejected"},"simple-transient-classifier":{"high_confidence_transient":"rapid-high-confidence","candidate_transient":"rapid-candidates","low_confidence_candidate":"rapid-slow-review"},"lightcurve-summary":"rapid-lightcurve-updates"}
```

`SPEAKER_TOPIC_RULES` must be valid JSON on **one line**.

## 2. Prepare PostgreSQL and categories

Run the migration once on an existing database:

```bash
docker compose run --rm db-init \
  python3 scripts/run_migration.py migrations/20261026_enrichment_identity.sql
```

Preview required AI-Scope categories:

```bash
docker compose run --rm --no-deps enricher \
  python3 scripts/sync_categories.py --dry-run
```

Create missing categories:

```bash
docker compose run --rm --no-deps enricher \
  python3 scripts/sync_categories.py
```

To remove only stale categories previously created by this tool:

```bash
docker compose run --rm --no-deps enricher \
  python3 scripts/sync_categories.py --prune --dry-run

docker compose run --rm --no-deps enricher \
  python3 scripts/sync_categories.py --prune
```

## 3. Start the pipeline

AI-Scope Kafka is on Docker network `data_portal_app-network`. Build and start
Arandu with the Kafka overlay and asynchronous-enrichment profile:

```bash
AI_SCOPE_KAFKA_NETWORK=data_portal_app-network \
docker compose -f docker-compose.yml -f docker-compose.kafka.yml \
  --profile async-enrichment \
  up -d --build \
  redis producer enricher worker slow-fanout slow-classifier slow-lightcurve \
  enrichment-result-worker speaker
```

Check that every service is running:

```bash
docker compose --profile async-enrichment ps
```

Watch the asynchronous branch:

```bash
docker compose logs -f slow-fanout slow-classifier slow-lightcurve \
  enrichment-result-worker speaker
```

## 4. What each service does

| Service | Input | Output | Purpose |
|---|---|---|---|
| `enricher` | `rapid:alerts` | enriched + slow-work streams | Runs fast triage. |
| `worker` | `rapid:alerts:enriched` | PostgreSQL + delivery stream | Stores the alert and fast result. |
| `slow-fanout` | `rapid:alerts:slow-enrichment` | one stream per model | Copies every alert to every slow model queue. |
| `slow-classifier` | `rapid:alerts:slow:classifier` | late-result stream | Runs the classifier in batches. |
| `slow-lightcurve` | `rapid:alerts:slow:lightcurve` | late-result stream | Runs light-curve features in batches. |
| `enrichment-result-worker` | late-result stream | PostgreSQL + delivery stream | Upserts slow results and emits an update. |
| `speaker` | delivery stream | AI-Scope Kafka | Publishes `alerts.category.<category>`. |

The initial Kafka event has `payload.arandu.delivery_kind = "triage"`.
Late-model events have `delivery_kind = "enrichment_update"`. Both use the
same `alert_id`; late events include their result in `payload.enrichments`.

## 5. Verify it works

```bash
docker compose run --rm db-init \
  python3 scripts/check_async_enrichment.py
```

Expected results:

- `slow_target_classifier` and `slow_target_lightcurve` lag eventually falls
  to zero when workers keep up.
- `database.late_enrichments` increases.
- `recent_late_results` contains non-null `result_key` values.

Read recent Kafka events for one category:

```bash
docker compose -f /home/schwarz/data_portal/docker-compose.yml exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic alerts.category.rapid-triage \
  --from-beginning --max-messages 10
```

Use the category name appropriate for the result you want to inspect.

## 6. Scale or move a model

Scale classifier workers locally:

```bash
docker compose --profile async-enrichment \
  up -d --scale slow-classifier=3 slow-classifier
```

Run the same model on another machine connected to the shared Redis and
PostgreSQL services:

```bash
python3 -m arandu.slow_enricher \
  --consumer gpu-node-01-classifier \
  --stream rapid:alerts:slow:classifier \
  --group slow_classifier \
  --plugins arandu.enrichers.simple_classifier \
  --batch 100
```

All classifier instances use the same consumer group, so Redis distributes
batches among them. If a model worker is offline, only its own queue grows;
fast triage and other slow models continue.

## 7. Add a slow model

1. Create `arandu/enrichers/my_model.py`:

   ```python
   from arandu.enrichment import EnrichmentResult

   ENRICHER_NAME = "my-model"
   ENRICHER_VERSION = "1.0.0"

   async def enrich_alert_batch(alerts, context):
       return [EnrichmentResult(alert=alert, value={"label": "interesting"}) for alert in alerts]
   ```

2. Add it to the one-line target map in `.env`:

   ```dotenv
   SLOW_ENRICHMENT_TARGETS={"classifier":"arandu.enrichers.simple_classifier","lightcurve":"arandu.enrichers.lightcurve_summary","my-model":"arandu.enrichers.my_model"}
   ```

3. Add a `slow-my-model` Compose service based on `slow-classifier`, changing:

   ```text
   --stream rapid:alerts:slow:my-model
   --group slow_my_model
   --plugins arandu.enrichers.my_model
   ```

4. Merge a route for its Kafka updates into the existing `SPEAKER_TOPIC_RULES`
   JSON object (do not replace the existing model rules):

   ```dotenv
   SPEAKER_TOPIC_RULES={"detection-quality":{"usable":"rapid-triage"},"my-model":"rapid-my-model"}
   ```

5. Sync categories, then recreate `slow-fanout`, `slow-my-model`, and
   `speaker`.

Slow model plugins must not modify the primary alert. They return a structured
result; Arandu stores and delivers it as an update.
