-- Silver layer (Phase 4): typed relational tables, natural iNaturalist keys, no jsonb.
-- Every table carries the technical columns
--   etl_created_at, etl_updated_at, etl_run_id, source_updated_at, source_file_path, record_hash.
-- `is_stub` rows are placeholders for referenced-but-not-yet-loaded taxa / places / projects /
-- users, so that every FK holds; a real row replaces the stub (stub source_updated_at = -infinity).
-- Idempotent: safe to re-apply. Run as dw_owner (see infrastructure/postgres/init/10_*.sh).

-- ------------------------------------------------------------------ shared entities
CREATE TABLE IF NOT EXISTS silver.users (
    user_id               bigint PRIMARY KEY,
    login                 text,
    name                  text,
    orcid                 text,
    user_created_at       timestamptz,
    observations_count    integer,
    identifications_count integer,
    species_count         integer,
    is_suspended          boolean,
    is_spam               boolean,
    site_id               integer,
    is_stub               boolean     NOT NULL DEFAULT false,
    etl_created_at        timestamptz NOT NULL DEFAULT now(),
    etl_updated_at        timestamptz NOT NULL DEFAULT now(),
    etl_run_id            uuid        NOT NULL,
    source_updated_at     timestamptz NOT NULL,
    source_file_path      text        NOT NULL,
    record_hash           char(64)    NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_users_login ON silver.users (login);

CREATE TABLE IF NOT EXISTS silver.taxa (
    taxon_id                    bigint PRIMARY KEY,
    name                        text,
    rank                        text,
    rank_level                  numeric(5,1),
    parent_id                   bigint,          -- not an FK: parents may arrive later
    ancestry                    text,
    iconic_taxon_id             bigint,
    iconic_taxon_name           text,
    preferred_common_name_pt_br text,
    is_active                   boolean,
    is_extinct                  boolean,
    observations_count          integer,
    wikipedia_url               text,
    -- enrichment columns: only /taxa/{ids} provides them
    english_common_name         text,
    establishment_means_brazil  text,
    iucn_status                 text,
    is_enriched                 boolean     NOT NULL DEFAULT false,
    enriched_at                 timestamptz,
    enrichment_hash             char(64),
    is_stub                     boolean     NOT NULL DEFAULT false,
    etl_created_at              timestamptz NOT NULL DEFAULT now(),
    etl_updated_at              timestamptz NOT NULL DEFAULT now(),
    etl_run_id                  uuid        NOT NULL,
    source_updated_at           timestamptz NOT NULL,
    source_file_path            text        NOT NULL,
    record_hash                 char(64)    NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_taxa_parent ON silver.taxa (parent_id);
CREATE INDEX IF NOT EXISTS ix_taxa_rank ON silver.taxa (rank);
CREATE INDEX IF NOT EXISTS ix_taxa_iconic ON silver.taxa (iconic_taxon_id);
CREATE INDEX IF NOT EXISTS ix_taxa_name ON silver.taxa (name);

CREATE TABLE IF NOT EXISTS silver.places (
    place_id            bigint PRIMARY KEY,
    place_uuid          uuid,
    name                text,
    display_name        text,
    slug                text,
    place_type          integer,
    admin_level         smallint,
    ancestor_place_ids  bigint[],
    parent_place_id     bigint,
    bbox_min_lat        double precision,
    bbox_min_lon        double precision,
    bbox_max_lat        double precision,
    bbox_max_lon        double precision,
    bbox_area           double precision,
    is_brazil_admin     boolean,
    is_stub             boolean     NOT NULL DEFAULT false,
    etl_created_at      timestamptz NOT NULL DEFAULT now(),
    etl_updated_at      timestamptz NOT NULL DEFAULT now(),
    etl_run_id          uuid        NOT NULL,
    source_updated_at   timestamptz NOT NULL,
    source_file_path    text        NOT NULL,
    record_hash         char(64)    NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_places_admin_level ON silver.places (admin_level);
CREATE INDEX IF NOT EXISTS ix_places_ancestors ON silver.places USING gin (ancestor_place_ids);

CREATE TABLE IF NOT EXISTS silver.projects (
    project_id          bigint PRIMARY KEY,
    title               text,
    slug                text,
    project_type        text,
    is_stub             boolean     NOT NULL DEFAULT false,
    etl_created_at      timestamptz NOT NULL DEFAULT now(),
    etl_updated_at      timestamptz NOT NULL DEFAULT now(),
    etl_run_id          uuid        NOT NULL,
    source_updated_at   timestamptz NOT NULL,
    source_file_path    text        NOT NULL,
    record_hash         char(64)    NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.photos (
    photo_id            bigint PRIMARY KEY,
    license_code        text,
    attribution         text,
    url_square          text,
    url_template        text,
    host                text,
    original_width      integer,
    original_height     integer,
    is_hidden           boolean,
    etl_created_at      timestamptz NOT NULL DEFAULT now(),
    etl_updated_at      timestamptz NOT NULL DEFAULT now(),
    etl_run_id          uuid        NOT NULL,
    source_updated_at   timestamptz NOT NULL,
    source_file_path    text        NOT NULL,
    record_hash         char(64)    NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_photos_license ON silver.photos (license_code);

CREATE TABLE IF NOT EXISTS silver.sounds (
    sound_id            bigint PRIMARY KEY,
    license_code        text,
    attribution         text,
    file_url            text,
    file_content_type   text,
    subtype             text,
    native_sound_id     text,
    is_hidden           boolean,
    etl_created_at      timestamptz NOT NULL DEFAULT now(),
    etl_updated_at      timestamptz NOT NULL DEFAULT now(),
    etl_run_id          uuid        NOT NULL,
    source_updated_at   timestamptz NOT NULL,
    source_file_path    text        NOT NULL,
    record_hash         char(64)    NOT NULL
);

-- ------------------------------------------------------------------ observations
CREATE TABLE IF NOT EXISTS silver.observations (
    observation_id                    bigint PRIMARY KEY,
    observation_uuid                  uuid,
    user_id                           bigint NOT NULL REFERENCES silver.users (user_id),
    taxon_id                          bigint REFERENCES silver.taxa (taxon_id),
    community_taxon_id                bigint REFERENCES silver.taxa (taxon_id),
    quality_grade                     text CHECK (quality_grade IN ('research', 'needs_id', 'casual')),
    species_guess                     text,
    description                       text,
    observed_on                       date,
    observed_at                       timestamptz,
    observed_on_string                text,
    observed_time_zone                text,
    created_at                        timestamptz NOT NULL,
    latitude                          double precision CHECK (latitude BETWEEN -90 AND 90),
    longitude                         double precision CHECK (longitude BETWEEN -180 AND 180),
    positional_accuracy_m             integer,
    public_positional_accuracy_m      integer,
    geoprivacy                        text,
    taxon_geoprivacy                  text,
    is_obscured                       boolean,
    place_guess                       text,
    license_code                      text,
    is_captive                        boolean,
    is_mappable                       boolean,
    is_spam                           boolean,
    identifications_count             integer,
    num_identification_agreements     integer,
    num_identification_disagreements  integer,
    comments_count                    integer,
    faves_count                       integer,
    cached_votes_total                integer,
    owners_identification_from_vision boolean,
    oauth_application_id              integer,
    site_id                           integer,
    uri                               text,
    is_deleted_in_source              boolean     NOT NULL DEFAULT false,
    etl_created_at                    timestamptz NOT NULL DEFAULT now(),
    etl_updated_at                    timestamptz NOT NULL DEFAULT now(),
    etl_run_id                        uuid        NOT NULL,
    source_updated_at                 timestamptz NOT NULL,
    source_file_path                  text        NOT NULL,
    record_hash                       char(64)    NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_observations_taxon ON silver.observations (taxon_id);
CREATE INDEX IF NOT EXISTS ix_observations_user ON silver.observations (user_id);
CREATE INDEX IF NOT EXISTS ix_observations_observed_on ON silver.observations (observed_on);
CREATE INDEX IF NOT EXISTS ix_observations_quality ON silver.observations (quality_grade);
CREATE INDEX IF NOT EXISTS ix_observations_source_updated ON silver.observations (source_updated_at);
CREATE INDEX IF NOT EXISTS brin_observations_created ON silver.observations USING brin (created_at);
CREATE INDEX IF NOT EXISTS ix_observations_obscured ON silver.observations (observation_id) WHERE is_obscured;

-- ------------------------------------------------------------------ taxon children
CREATE TABLE IF NOT EXISTS silver.taxon_ancestors (
    taxon_id            bigint   NOT NULL REFERENCES silver.taxa (taxon_id),
    ancestor_taxon_id   bigint   NOT NULL REFERENCES silver.taxa (taxon_id),
    depth               smallint NOT NULL,        -- 0 = root (Life), increasing
    etl_created_at      timestamptz NOT NULL DEFAULT now(),
    etl_updated_at      timestamptz NOT NULL DEFAULT now(),
    etl_run_id          uuid        NOT NULL,
    source_updated_at   timestamptz NOT NULL,
    source_file_path    text        NOT NULL,
    record_hash         char(64)    NOT NULL,
    PRIMARY KEY (taxon_id, ancestor_taxon_id)
);
CREATE INDEX IF NOT EXISTS ix_taxon_ancestors_ancestor ON silver.taxon_ancestors (ancestor_taxon_id);

CREATE TABLE IF NOT EXISTS silver.taxon_conservation_statuses (
    conservation_status_id bigint PRIMARY KEY,
    taxon_id            bigint NOT NULL REFERENCES silver.taxa (taxon_id),
    place_id            bigint REFERENCES silver.places (place_id),
    status              text,
    iucn                smallint,
    authority           text,
    geoprivacy          text,
    url                 text,
    source_created_at   timestamptz,
    etl_created_at      timestamptz NOT NULL DEFAULT now(),
    etl_updated_at      timestamptz NOT NULL DEFAULT now(),
    etl_run_id          uuid        NOT NULL,
    source_updated_at   timestamptz NOT NULL,
    source_file_path    text        NOT NULL,
    record_hash         char(64)    NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_tcs_taxon ON silver.taxon_conservation_statuses (taxon_id);
CREATE INDEX IF NOT EXISTS ix_tcs_place ON silver.taxon_conservation_statuses (place_id);

-- ------------------------------------------------------------------ observation children
CREATE TABLE IF NOT EXISTS silver.observation_photos (
    observation_photo_id   bigint PRIMARY KEY,
    observation_photo_uuid uuid,
    observation_id      bigint NOT NULL REFERENCES silver.observations (observation_id),
    photo_id            bigint NOT NULL REFERENCES silver.photos (photo_id),
    position            smallint,
    etl_created_at      timestamptz NOT NULL DEFAULT now(),
    etl_updated_at      timestamptz NOT NULL DEFAULT now(),
    etl_run_id          uuid        NOT NULL,
    source_updated_at   timestamptz NOT NULL,
    source_file_path    text        NOT NULL,
    record_hash         char(64)    NOT NULL,
    UNIQUE (observation_id, photo_id)
);
CREATE INDEX IF NOT EXISTS ix_observation_photos_photo ON silver.observation_photos (photo_id);

CREATE TABLE IF NOT EXISTS silver.observation_sounds (
    observation_id      bigint NOT NULL REFERENCES silver.observations (observation_id),
    sound_id            bigint NOT NULL REFERENCES silver.sounds (sound_id),
    observation_sound_id bigint,
    etl_created_at      timestamptz NOT NULL DEFAULT now(),
    etl_updated_at      timestamptz NOT NULL DEFAULT now(),
    etl_run_id          uuid        NOT NULL,
    source_updated_at   timestamptz NOT NULL,
    source_file_path    text        NOT NULL,
    record_hash         char(64)    NOT NULL,
    PRIMARY KEY (observation_id, sound_id)
);

CREATE TABLE IF NOT EXISTS silver.identifications (
    identification_id   bigint PRIMARY KEY,
    identification_uuid uuid,
    observation_id      bigint NOT NULL REFERENCES silver.observations (observation_id),
    user_id             bigint NOT NULL REFERENCES silver.users (user_id),
    taxon_id            bigint NOT NULL REFERENCES silver.taxa (taxon_id),
    previous_observation_taxon_id bigint,
    category            text,
    is_current          boolean NOT NULL,
    is_own_observation  boolean,
    is_disagreement     boolean,
    is_vision           boolean,
    is_hidden           boolean,
    body                text,
    created_at          timestamptz NOT NULL,
    etl_created_at      timestamptz NOT NULL DEFAULT now(),
    etl_updated_at      timestamptz NOT NULL DEFAULT now(),
    etl_run_id          uuid        NOT NULL,
    source_updated_at   timestamptz NOT NULL,
    source_file_path    text        NOT NULL,
    record_hash         char(64)    NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_identifications_observation ON silver.identifications (observation_id);
CREATE INDEX IF NOT EXISTS ix_identifications_taxon ON silver.identifications (taxon_id);
CREATE INDEX IF NOT EXISTS ix_identifications_user ON silver.identifications (user_id);
CREATE INDEX IF NOT EXISTS ix_identifications_created ON silver.identifications (created_at);

CREATE TABLE IF NOT EXISTS silver.observation_places (
    observation_id      bigint NOT NULL REFERENCES silver.observations (observation_id),
    place_id            bigint NOT NULL REFERENCES silver.places (place_id),
    etl_created_at      timestamptz NOT NULL DEFAULT now(),
    etl_updated_at      timestamptz NOT NULL DEFAULT now(),
    etl_run_id          uuid        NOT NULL,
    source_updated_at   timestamptz NOT NULL,
    source_file_path    text        NOT NULL,
    record_hash         char(64)    NOT NULL,
    PRIMARY KEY (observation_id, place_id)
);
CREATE INDEX IF NOT EXISTS ix_observation_places_place ON silver.observation_places (place_id);

CREATE TABLE IF NOT EXISTS silver.annotations (
    annotation_uuid         uuid PRIMARY KEY,
    observation_id          bigint NOT NULL REFERENCES silver.observations (observation_id),
    user_id                 bigint REFERENCES silver.users (user_id),
    controlled_attribute_id integer NOT NULL,
    controlled_value_id     integer NOT NULL,
    vote_score              integer,
    etl_created_at      timestamptz NOT NULL DEFAULT now(),
    etl_updated_at      timestamptz NOT NULL DEFAULT now(),
    etl_run_id          uuid        NOT NULL,
    source_updated_at   timestamptz NOT NULL,
    source_file_path    text        NOT NULL,
    record_hash         char(64)    NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_annotations_observation ON silver.annotations (observation_id);
CREATE INDEX IF NOT EXISTS ix_annotations_attr_value ON silver.annotations (controlled_attribute_id, controlled_value_id);

CREATE TABLE IF NOT EXISTS silver.comments (
    comment_id          bigint PRIMARY KEY,
    comment_uuid        uuid,
    observation_id      bigint NOT NULL REFERENCES silver.observations (observation_id),
    user_id             bigint REFERENCES silver.users (user_id),
    body                text,
    created_at          timestamptz,
    is_hidden           boolean,
    etl_created_at      timestamptz NOT NULL DEFAULT now(),
    etl_updated_at      timestamptz NOT NULL DEFAULT now(),
    etl_run_id          uuid        NOT NULL,
    source_updated_at   timestamptz NOT NULL,
    source_file_path    text        NOT NULL,
    record_hash         char(64)    NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_comments_observation ON silver.comments (observation_id);

CREATE TABLE IF NOT EXISTS silver.observation_projects (
    project_observation_id   bigint PRIMARY KEY,
    project_observation_uuid uuid,
    observation_id      bigint NOT NULL REFERENCES silver.observations (observation_id),
    project_id          bigint NOT NULL REFERENCES silver.projects (project_id),
    added_by_user_id    bigint,
    etl_created_at      timestamptz NOT NULL DEFAULT now(),
    etl_updated_at      timestamptz NOT NULL DEFAULT now(),
    etl_run_id          uuid        NOT NULL,
    source_updated_at   timestamptz NOT NULL,
    source_file_path    text        NOT NULL,
    record_hash         char(64)    NOT NULL,
    UNIQUE (observation_id, project_id)
);

CREATE TABLE IF NOT EXISTS silver.observation_field_values (
    ofv_id              bigint PRIMARY KEY,
    ofv_uuid            uuid,
    observation_id      bigint NOT NULL REFERENCES silver.observations (observation_id),
    field_id            integer NOT NULL,
    field_name          text,
    value               text,
    datatype            text,
    user_id             bigint,
    etl_created_at      timestamptz NOT NULL DEFAULT now(),
    etl_updated_at      timestamptz NOT NULL DEFAULT now(),
    etl_run_id          uuid        NOT NULL,
    source_updated_at   timestamptz NOT NULL,
    source_file_path    text        NOT NULL,
    record_hash         char(64)    NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_ofv_observation ON silver.observation_field_values (observation_id);
CREATE INDEX IF NOT EXISTS ix_ofv_field ON silver.observation_field_values (field_id);

-- ------------------------------------------------------------------ staging (run-scoped)
-- Same columns as the Silver table, no keys; rows are tagged with etl_run_id and deleted
-- after a successful merge.
DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['users', 'taxa', 'places', 'projects', 'photos', 'sounds',
        'observations', 'taxon_ancestors', 'taxon_conservation_statuses', 'observation_photos',
        'observation_sounds', 'identifications', 'observation_places', 'annotations',
        'comments', 'observation_projects', 'observation_field_values'] LOOP
        EXECUTE format('CREATE TABLE IF NOT EXISTS staging.%I (LIKE silver.%I INCLUDING DEFAULTS)', t, t);
        EXECUTE format('CREATE INDEX IF NOT EXISTS %I ON staging.%I (etl_run_id)', 'ix_stg_' || t || '_run', t);
    END LOOP;
END $$;

GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA silver, staging TO :"etl_user";
GRANT SELECT ON ALL TABLES IN SCHEMA silver TO :"dbt_user";

-- the merge uses ON COMMIT DROP temp tables (PUBLIC has no rights on this database)
SELECT format('GRANT TEMPORARY ON DATABASE %I TO %I', current_database(), :'etl_user') \gexec
