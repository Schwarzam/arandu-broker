# Replaying Roman RAPID Rally alerts

## What is being replayed

The public bucket `s3://roman-rapid-rally` contains preliminary Roman RAPID
pipeline output. The alert packets are under the `packet/` prefix of each
dataset:

```text
/home/astrodados4/downloads/RAPID_RALLY/
  cosmos/packet/<difference-id>/1/packets/*.avro
  hltds/packet/<difference-id>/1/packets/*.avro
  kepler/packet/<difference-id>/1/packets/*.avro
  synthetic/hltds-injected/packet/<difference-id>/1/packets/*.avro
```

The sync also downloads the manifest, packet summary, forced-photometry, and
external-catalog tables beside the Avro files. The `packets/*.avro` files are
the alerts themselves. They are Avro object-container files using deflate
compression; a file can contain multiple alert records.

The bucket README reports these totals:

| Dataset | Alert files | Alerts |
|---|---:|---:|
| `cosmos` | 570 | 454,255 |
| `hltds` | 828 | 440,147 |
| `synthetic/hltds-injected` | 828 | 539,236 |
| `kepler` | 7,466 | 12,653,690 |
| **Total** | **9,692** | **14,087,328** |

This is preliminary, unvetted test output. The bucket README explicitly warns
that no quality cut was applied and that many crowded-field alerts are not
astrophysical transients.

## Alert contents

The packets use schema `rapid.v00_10.alert`. A top-level record contains:

- `schemaVersion`, `pipelineVersion`, and `timeProcessedMjd`;
- `diaSourceId` and the triggering `diaSource` measurement;
- `prvDiaSources`, the previous detections for the same object;
- `diaObject`, the accumulated object/light-curve summary;
- optional `prvDiaForcedSources` forced-photometry history;
- optional `ssMatches`, `refStarMatches`, `refGalaxyMatches`, `nedMatches`,
  `lvsMatches`, and `gaiaMatches` catalog associations;
- `cutoutDifference`, `cutoutScience`, and `cutoutReference` FITS byte arrays.

Useful detection fields include position (`ra`, `dec`), detector coordinates,
filter `band`, difference-image flux and uncertainty (`psfFlux`, `psfFluxErr`),
`snr`, `isNegative`, fit flags, `field`, `hp6`, `hp9`, `diffImageId`, and the
Roman program/visit identifiers. Fluxes are in nJy and times are MJD on the
UTC scale in this schema.

## How Arandu currently differs

`arandu.producer` currently generates synthetic alerts or RomanTDS-derived
simulated alerts and encodes Arandu's built-in `rapid.v01_00.alert` schema.
The Redis raw stream contract is:

```text
stream: rapid:alerts
fields:
  schema:     rapid.v01_00.alert
  schema_key: rapid:schema:v01_00
  diaSourceId: <UTF-8 decimal ID>
  created_utc: <ISO-8601 timestamp>
  payload:    schemaless Avro bytes
```

The current producer and database worker cannot consume a Rally record
directly. Important schema differences include:

| Rally `v00_10` | Arandu `v01_00` | Replay action |
|---|---|---|
| `diaSource.expId` | `diaSource.visit` / `expid` | Define an explicit mapping; do not guess from the ID. |
| `midpointMjd` | `midpointMjdTai` | Map deliberately and record that the source value is UTC. |
| `timeProcessedMjd` | `timeProcessedMjdTai` | Map deliberately or leave unavailable. |
| `isNegative` | `isdiffpos` | Define the polarity convention explicitly. |
| `cutoutReference` | `cutoutTemplate` | Map only as a compatibility alias. |
| `ssMatches` and catalog matches | no equivalent fields | Preserve in a sidecar or extend Arandu's schema/models. |
| `program`, `plan`, `pass`, `segment`, `observation`, `exposure` | no direct v01.00 equivalents | Preserve in a sidecar or extend the schema. |

The nested `diaSource`, `diaObject`, and forced-source records also have
different field sets and names. Silent field-name guessing is unsafe for
science data.

## Directly adopting the Rally schema

Since the database will be reset, Arandu can adopt `rapid.v00_10.alert`
directly and avoid a lossy `v00_10 -> v01_00` adapter. This is a coordinated
application change, not just a producer setting. Update all of these together:

1. Replace the built-in schema loaded by `arandu.producer` and the fallback in
   `arandu.schema_registry` with the Rally writer schema.
2. Make the producer read the Avro object-container files with
   `fastavro.reader()` and emit each decoded record as schemaless bytes, while
   preserving the Rally schema metadata and `rapid.v00_10.alert` schema key.
3. Update `worker.py`, `models.py`, and `docs/schema.sql` for Rally field names
   such as `expId`, `midpointMjd`, `timeProcessedMjd`, and `cutoutReference`.
4. Decide where the Rally-only catalog matches and provenance fields live.
   They should either be persisted in new tables/JSON columns or explicitly
   retained in the raw payload; silently dropping them defeats replay.
5. Update enrichers and tests that currently expect v01.00 names such as
   `midpointMjdTai`, `visit`, `isdiffpos`, or `cutoutTemplate`.
6. Reset and recreate the database only after the code and schema agree. Use a
   fresh Redis stream/schema key for the first replay so old v01.00 messages
   cannot be decoded as v00.10 records.

With this approach, the raw Redis contract remains the same shape, but its
schema values become:

```text
schema:     rapid.v00_10.alert
schema_key: rapid:schema:v00_10
payload:    schemaless Avro bytes written with the Rally schema
```

The replay producer now supports `--source rapid-rally`. It is finite by
default: it reads the selected dataset once and exits. Add `--rally-loop` only
when deliberately replaying the same archive repeatedly. A loop reuses the
real Rally `diaSourceId`s, so it should normally target a separate test stream
or a consumer/database with an explicit duplicate policy.

The producer checkpoints the source file and record after `XADD` succeeds and
can continue from that position with `--rally-resume`. It uses the real Rally
`diaSourceId` for reproducible IDs and de-duplication.

## Recommended implementation

Add a third producer mode, for example `--source rapid-rally`, rather than
replacing the existing synthetic/RomanTDS modes. The mode should:

1. Walk the selected dataset's `packet/*/*/packets/*.avro` files in a stable
   sorted order.
2. Use `fastavro.reader()` to read the Avro container and preserve its writer
   schema and metadata for diagnostics.
3. Emit each decoded `v00_10` record using the adopted Rally schema and the
   existing Redis fields above.
5. Add controls for dataset, start file/record, maximum alerts, rate, and
   whether FITS cutouts are retained. The default should be finite and
   non-destructive; looping the archive should require an explicit flag.
6. Use the real `diaSourceId` as the Redis message key and payload field for
   reproducibility. Do not allocate new IDs unless a deliberate de-duplication
   policy requires it.

The producer should checkpoint the current file and record only after the
Redis `XADD` succeeds. A replay run should use a separate stream, such as
`rapid:rally:alerts`, until the adapter has passed validation. Then either
configure `enricher` with `--input-stream rapid:rally:alerts` or set the
corresponding Compose environment variable. Do not mix replay and synthetic
alerts in the same stream without an explicit ID and provenance policy.

## Validation before switching the live producer

Run a small sample first:

```bash
docker compose run --rm --no-deps producer \
  python3 -m arandu.producer \
  --source rapid-rally \
  --rally-root /data/rapid-rally \
  --rally-dataset cosmos \
  --stream rapid:rally:alerts \
  --max-alerts 100 \
  --rate 1
```

Use `--rally-resume` after an interrupted run. Use `--rally-loop` only for an
intentional repeat; it is not enabled by default.

Validate that:

- every emitted payload decodes with the schema registered at `schema_key`;
- `diaSourceId` is identical in the Redis field and decoded payload;
- `diaSource`, `diaObject`, previous detections, and cutouts survive the
  conversion;
- the Arandu worker can insert the sample without schema or database errors;
- repeated delivery is harmless and does not create duplicate primary keys;
- the selected rate and checkpoint resume do not skip or duplicate records.

Only after that sample is clean should the Compose producer volume mount
`/home/astrodados4/downloads/RAPID_RALLY` and the producer command be changed
from the current RomanTDS source to the replay source. Keep the original
producer mode available as a rollback.
