-- Phase 6: deletion detection (id-only sweep against the API). Idempotent.
-- is_deleted_in_source already exists (Phase 4). The merge never touches these columns, so a
-- re-ingested version keeps its deletion status; the sweep re-checks ids over time.
ALTER TABLE silver.observations
    ADD COLUMN IF NOT EXISTS deleted_detected_at timestamptz,
    ADD COLUMN IF NOT EXISTS deletion_checked_at timestamptz;
CREATE INDEX IF NOT EXISTS ix_observations_deletion_checked
    ON silver.observations (deletion_checked_at NULLS FIRST, observation_id);
CREATE INDEX IF NOT EXISTS ix_observations_deleted
    ON silver.observations (observation_id) WHERE is_deleted_in_source;
