# arandu Pipeline Schematics

This document summarizes what the current pipeline does, using the implementation in:

- `arandu/producer.py`
- `arandu/enricher.py`
- `arandu/enrichment.py`
- `arandu/worker.py`
- `arandu/speaker.py`
- `arandu/models.py`
- `arandu/db.py`

The default runtime path is:

`producer -> Redis raw stream -> enricher -> Redis enriched stream -> worker -> Postgres + cutout files`

When `SPEAKER_ENABLED=true`, the worker appends `speaker -> ADSS` as its final,
bulk-delivery stage.

## 1. High-level pipeline

```mermaid
flowchart LR
    P["producer.py\nSynthetic RAPID alert generator"] -->|XADD Avro payload| R1["Redis raw stream\nrapid:alerts"]
    P -->|SET writer schema| RS["Redis schema key\nrapid:schema:v01_00"]

    R1 -->|XREADGROUP / XAUTOCLAIM| E["enricher.py\nconsumer group: alert_enrich"]
    RS --> E
    E -->|optional DB history lookups\nvia EnrichmentContext| PGH["Postgres history reads\nDiaSource / Alert"]
    E -->|plugin enrich_alert(alert, context)| PL["Plugin\nsimple_classifier by default"]
    PL --> E
    E -->|XADD enriched Avro payload\n+ metadata| R2["Redis enriched stream\nrapid:alerts:enriched"]
    E -->|XACK raw message after publish| R1

    R2 -->|XREADGROUP / XAUTOCLAIM| W["worker.py\nconsumer group: db_ingest"]
    RS --> W
    W -->|decode + normalize + bulk upsert| PG["Postgres schema\narandu"]
    W -->|optional FITS write| FS["CUTOUT_DIR\n<diaSourceId>/{difference,science,template}.fits"]
    W -->|store URL paths| PG
    W -->|committed alert batches| SP["speaker.py\nADSS bulk publisher"]
    SP -->|POST /alerts/ingest/bulk| ADSS["ADSS alert service"]
    W -->|XACK enriched message after DB + ADSS success| R2

    M["monitor.py"] --> R1
    M --> R2
    M --> PG
    M --> FS
```

## 2. What one alert does

```mermaid
sequenceDiagram
    participant P as Producer
    participant RR as Redis raw stream
    participant E as Enricher
    participant DB as Postgres
    participant RE as Redis enriched stream
    participant W as Worker
    participant FS as Cutout filesystem
    participant ADSS as ADSS

    P->>RR: XADD raw alert\nschema_key + created_utc + payload
    E->>RR: XREADGROUP / XAUTOCLAIM
    E->>RR: GET schema_key
    E->>E: Decode Avro payload
    E->>DB: Optional history reads via EnrichmentContext
    E->>E: Run plugin enrich_alert(...)
    E->>RE: XADD enriched alert\n+ enriched_utc + enricher_name + version + enrichment JSON
    E->>RR: XACK + XDEL raw message

    W->>RE: XREADGROUP / XAUTOCLAIM
    W->>RE: GET schema_key
    W->>W: Decode Avro payload
    W->>DB: Begin transaction
    W->>FS: Optionally write 3 FITS cutouts
    W->>DB: Upsert dia_object
    W->>DB: Upsert dia_source current row
    W->>DB: Upsert dia_source history rows
    W->>DB: Upsert dia_forced_source rows
    W->>DB: Upsert ss_source / mpc_orbits
    W->>DB: Upsert alert row
    W->>DB: Upsert enrichment row
    W->>DB: Commit
    W->>W: Map committed records to ADSS bulk payload
    W->>ADSS: POST /alerts/ingest/bulk
    W->>RE: XACK + XDEL enriched message
```

## 3. Retry and delivery semantics

```mermaid
flowchart TD
    A["Message delivered from Redis consumer group"] --> B{"Decoded?"}
    B -- No --> C["Leave pending\nnot ACKed"]
    B -- Yes --> D{"Stage work succeeds?"}
    D -- No --> E["Leave pending\nnot ACKed"]
    D -- Yes --> F["ACK message"]
    C --> G["Later startup uses XAUTOCLAIM\nfor idle pending messages"]
    E --> G
```

The code uses the same safety pattern in both consumers:

- `enricher.py`: ACKs only after the enriched message is published.
- `worker.py`: ACKs only after the Postgres transaction and optional ADSS bulk publish complete.
- both use `XAUTOCLAIM` on startup to reclaim pending messages from crashed consumers.
- the worker uses `ON CONFLICT DO NOTHING`, so replays are intentionally idempotent.

## 4. Data transformation inside the worker

One enriched alert is expanded into normalized rows like this:

| Alert payload section | Destination |
|---|---|
| `diaObject` | `arandu.dia_object` |
| `diaSource` | `arandu.dia_source` |
| `prvDiaSources[]` | `arandu.dia_source` |
| `prvDiaForcedSources[]` | `arandu.dia_forced_source` |
| `ssSource` | `arandu.ss_source` |
| `mpc_orbits` | `arandu.mpc_orbits` |
| top-level alert fields | `arandu.alert` |
| enrichment metadata from Redis fields | `arandu.enrichment` |
| cutout bytes | filesystem files, then URL paths stored in `arandu.alert` |

Normalization details from `worker.py`:

- Avro camelCase fields are converted to snake_case for Peewee/Postgres.
- special orbital fields are remapped:
  - `Omega -> ascending_node`
  - `omega -> argument_of_periapsis`
  - `M -> mean_anomaly`
  - `H -> absolute_magnitude`
  - `G -> slope_parameter`
- bulk inserts are attempted first; failed batches fall back to per-alert inserts.

## 5. Database schematic

```mermaid
erDiagram
    DIA_OBJECT ||--o{ DIA_SOURCE : "dia_object_id"
    DIA_OBJECT ||--o{ DIA_FORCED_SOURCE : "dia_object_id"
    DIA_SOURCE ||--|| ALERT : "dia_source_id"
    ALERT ||--o| SS_SOURCE : "dia_source_id"
    ALERT ||--|| ENRICHMENT : "dia_source_id"

    DIA_OBJECT {
        bigint dia_object_id PK
        double ra
        double dec
        int n_dia_sources
        double first_dia_source_mjd_tai
        double last_dia_source_mjd_tai
    }

    DIA_SOURCE {
        bigint dia_source_id PK
        bigint dia_object_id FK
        double midpoint_mjd_tai
        double ra
        double dec
        real psf_flux
        real snr
        real reliability
    }

    DIA_FORCED_SOURCE {
        bigint dia_forced_source_id PK
        bigint dia_object_id FK
        double midpoint_mjd_tai
        double ra
        double dec
        real psf_flux
    }

    ALERT {
        bigint dia_source_id PK, FK
        text target_name
        text cutout_difference
        text cutout_science
        text cutout_template
        timestamptz ingested_at
    }

    SS_SOURCE {
        bigint ss_source_id PK
        bigint dia_source_id FK
        bigint ss_object_id
        double heliocentric_x
        double heliocentric_y
        double heliocentric_z
    }

    ENRICHMENT {
        bigint enrichment_id PK
        bigint dia_source_id FK
        text enricher_name
        text version
        jsonb value
        timestamptz enriched_at
        jsonb additionals
    }

    MPC_ORBITS {
        text id PK
        double a
        double e
        double incl
        double ascending_node
        double argument_of_periapsis
        double mean_anomaly
    }
```

## 6. DB layout in words

```mermaid
flowchart TD
    DS["dia_source\ncurrent detection + previous detections"] --> A["alert\none top-level row per ingested alert"]
    DS --> EN["enrichment\nversioned model predictions (0..N)"]
    A --> SS["ss_source\nsolar-system association if present"]
    DO["dia_object\nobject-level aggregate state"] --> DS
    DO --> DFS["dia_forced_source\nforced photometry history"]
    MPC["mpc_orbits\norbital elements"] -. optional payload branch .-> A
```

Important relationship notes from the models:

- `alert` is effectively the central per-ingested-alert table.
- `enrichment` is an append-only, many-to-one relation to `dia_source`; a
  source can have results from multiple model names and versions.
- `ss_source` hangs off `alert`, not directly off `dia_source` in the ORM model.
- `dia_source` contains both the current detection and historical detections from `prvDiaSources`.
- `mpc_orbits` is currently stored as a standalone keyed table with no foreign key.

## 7. Runtime configuration defaults

From `db.py`, the default names are:

- raw stream: `rapid:alerts`
- enriched stream: `rapid:alerts:enriched`
- enricher consumer group: `alert_enrich`
- worker consumer group: `db_ingest`
- Postgres schema: `arandu`
- cutout directory: `data/cutouts`
- cutout base URL: `http://localhost:8080/cutouts`

## 8. Operational mental model

If you want to reason about failures, think of the system as two durable queue boundaries:

1. raw Redis stream before enrichment
2. enriched Redis stream before database ingest

Each boundary is protected by consumer-group pending state plus delayed ACKs. The
worker then fans one alert out into the normalized database tables and optional
filesystem artifacts.  With `SPEAKER_ENABLED=true`, it finishes by sending the
same committed alert batch to ADSS using `speaker.py`; a failed delivery leaves
the Redis messages pending for redelivery.
