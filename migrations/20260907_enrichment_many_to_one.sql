-- Upgrade the original one-to-one enrichment extension into a versioned,
-- append-only prediction table. Run once against an existing installation.
BEGIN;

ALTER TABLE arandu.alert
    DROP COLUMN IF EXISTS observation_reason;

ALTER TABLE arandu.enrichment
    ADD COLUMN IF NOT EXISTS enrichment_id bigserial,
    ADD COLUMN IF NOT EXISTS enricher_name text,
    ADD COLUMN IF NOT EXISTS version text,
    ADD COLUMN IF NOT EXISTS value jsonb,
    ADD COLUMN IF NOT EXISTS additionals jsonb NOT NULL DEFAULT '{}'::jsonb;

-- Preserve the old scalar output as a structured legacy prediction.
UPDATE arandu.enrichment
SET
    enricher_name = COALESCE(enricher_name, enriched_by, 'legacy'),
    version = COALESCE(version, 'legacy'),
    enriched_at = COALESCE(enriched_at, now()),
    value = COALESCE(
        value,
        jsonb_strip_nulls(
            jsonb_build_object(
                'target_name', target_name,
                'reliability', reliability
            )
        )
    ),
    additionals = additionals || jsonb_strip_nulls(jsonb_build_object('source_msg_id', source_msg_id));

ALTER TABLE arandu.enrichment
    ALTER COLUMN enrichment_id SET NOT NULL,
    ALTER COLUMN enricher_name SET NOT NULL,
    ALTER COLUMN version SET NOT NULL,
    ALTER COLUMN enriched_at SET NOT NULL,
    ALTER COLUMN enriched_at SET DEFAULT now();

ALTER TABLE arandu.enrichment
    DROP CONSTRAINT IF EXISTS enrichment_pkey,
    DROP CONSTRAINT IF EXISTS enrichment_dia_source_id_fkey,
    ADD CONSTRAINT enrichment_pkey PRIMARY KEY (enrichment_id),
    ADD CONSTRAINT enrichment_dia_source_id_fkey
        FOREIGN KEY (dia_source_id)
        REFERENCES arandu.dia_source (dia_source_id)
        ON DELETE CASCADE;

ALTER TABLE arandu.enrichment
    DROP COLUMN IF EXISTS observation_reason,
    DROP COLUMN IF EXISTS target_name,
    DROP COLUMN IF EXISTS reliability,
    DROP COLUMN IF EXISTS enriched_by,
    DROP COLUMN IF EXISTS source_msg_id;

CREATE INDEX IF NOT EXISTS alert_ingested_idx ON arandu.alert (ingested_at);
CREATE INDEX IF NOT EXISTS enrichment_dia_source_idx ON arandu.enrichment (dia_source_id);
CREATE INDEX IF NOT EXISTS enrichment_enriched_at_idx ON arandu.enrichment (enriched_at);
CREATE INDEX IF NOT EXISTS enrichment_enricher_name_idx ON arandu.enrichment (enricher_name);

COMMIT;
