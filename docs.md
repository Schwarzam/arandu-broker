# arandu — reference docs

## `monitor.py` stats

Run `python monitor.py` for a live dashboard. It has four panels.

### Pipeline
End-to-end throughput of producer → Redis → worker → Postgres.

| Stat | Meaning |
|------|---------|
| **produced total** | Total alerts ever added to the Redis stream (`XINFO STREAM entries-added`). |
| **produced /s** | Rate alerts are being pushed into Redis, since the last refresh. |
| **ingested total** | Rows in the `alert` table = alerts fully written to Postgres. |
| **ingested /s** | Rate alerts are being written to Postgres, since the last refresh. |
| **peak ingest /s** | Highest ingest rate seen since the monitor started. |
| **avg ingest /s** | Average ingest rate over the whole monitor session. |
| **backlog** | `produced − ingested`: alerts in Redis not yet in the DB. Green = 0 (caught up), yellow = falling behind, red = far behind. |
| **unacked (pending)** | Messages delivered to a worker but not yet `XACK`'d (in flight or from a crashed worker). |

### Redis
Status dot is green when Redis is reachable. Sub-line shows `stream`, `length`
(entries not yet trimmed) and `entries_added` (lifetime total). Per consumer group:

| Column | Meaning |
|--------|---------|
| **group** | Consumer-group name (default `db_ingest`). |
| **consumers** | Number of worker processes registered in the group. |
| **pending** | Messages delivered but not yet acknowledged by that group. |
| **lag** | Messages in the stream the group has not yet read at all. |

### Postgres
Status dot green when reachable. Sub-line shows the schema and count mode
(`estimate` = fast `pg_stat_user_tables`, `exact` = `SELECT count(*)` via `--exact`).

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
`--exact` (exact row counts), `--disk` (compute cutout size).

---

## Postgres tables (`arandu` schema)

The schema is normalized from the RAPID v01.00 Avro alert. One incoming alert
writes to several tables.

| Table | What it holds |
|-------|---------------|
| **`alert`** | Top-level alert record: `diaSourceId` (PK), `observation_reason`, `target_name`, the three cutout URLs (`cutoutDifference/Science/Template`, NULL if not saved), and `ingested_at`. One row per alert. |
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
- `dia_source.diaObjectId`, `dia_source.midpointMjdTai`, `dia_forced_source.diaObjectId`, `ss_source.diaSourceId`, `alert.ingested_at`: plain lookup indexes.
