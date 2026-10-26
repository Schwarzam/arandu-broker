-- Existing enrichments are append-only and may legitimately contain multiple
-- results for one source/model/version. New late results receive a deterministic
-- key, making their retries idempotent without rewriting historical rows.
DROP INDEX IF EXISTS arandu.enrichment_result_identity_idx;

ALTER TABLE arandu.enrichment
    ADD COLUMN IF NOT EXISTS result_key text;

CREATE UNIQUE INDEX IF NOT EXISTS enrichment_result_key_idx
    ON arandu.enrichment (result_key);
