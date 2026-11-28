# Silver data model (PostgreSQL) – proposal

**Status:** proposal from Phase 1, **pending user validation**. No DDL is applied yet.
**Based on:** the real payloads in `docs/api_samples/` (see `phase1_api_exploration.md`).

## 1. Principles

- Bronze (MinIO) holds the raw API JSON unchanged. Silver is **relational and typed**: no `jsonb` columns, no Delta/Iceberg/Hudi/Parquet.
- Schema `silver`. Names in `snake_case`. All timestamps are `timestamptz` stored in **UTC**. `observed_on` stays a local `date`.
- Primary keys are the **iNaturalist ids** (natural keys, `bigint`). There are no surrogate keys in Silver; Gold can add them.
- Each entity is loaded from the newest version seen. Upserts are idempotent and guarded by `source_updated_at` and `record_hash`.
- Fields that are always null or empty in the sample (`map_scale`, `time_zone`, `votes`, `faves`, `outlinks`, `flags`), derived fields (`ident_taxon_ids`, `non_owner_ids`, `*_details`, `reviewed_by`) and redundant ones (`location`, which duplicates `geojson`) are **not** loaded. They stay available in Bronze.

### 1.1 Technical columns (every Silver table)

| Column | Type | Meaning |
|---|---|---|
| `etl_created_at` | `timestamptz not null default now()` | first time the row was inserted |
| `etl_updated_at` | `timestamptz not null default now()` | last time the row really changed (`record_hash` differed) |
| `etl_run_id` | `uuid not null` → `metadata.etl_runs` | run that last wrote the row |
| `source_updated_at` | `timestamptz` | `updated_at` from the source. For entities without their own `updated_at` (photos, sounds, users, annotations, ofvs, observation-child links), it is the parent observation's `updated_at` |
| `source_file_path` | `text not null` | Bronze object key the row came from, e.g. `s3://bronze/inaturalist/observations/full/created_month=2026-10/run=<uuid>/id_above=000000000.json` |
| `record_hash` | `char(64) not null` | SHA-256 of the canonical JSON (sorted keys) of the business columns mapped from the source. Used to skip no-op updates |

Conflict rule on every upsert: `ON CONFLICT (pk) DO UPDATE … WHERE excluded.source_updated_at >= target.source_updated_at AND excluded.record_hash <> target.record_hash`. Older versions never overwrite newer ones, and unchanged rows are not rewritten.

## 2. Tables

### 2.1 `silver.observations`

**Grain:** one row per iNaturalist observation (latest version). **PK:** `observation_id`.
**Source:** `/observations` `results[]`. Expected size ≈ 5.8 M rows.

| Column | Type | Source / note |
|---|---|---|
| `observation_id` | `bigint` PK | `id` |
| `observation_uuid` | `uuid not null unique` | `uuid` |
| `user_id` | `bigint not null` FK → users | `user.id` |
| `taxon_id` | `bigint null` FK → taxa | `taxon.id` (null 3.3 %) |
| `community_taxon_id` | `bigint null` FK → taxa | null 75.7 % |
| `quality_grade` | `text not null` check in (`research`,`needs_id`,`casual`) | |
| `species_guess` | `text` | null 25 % |
| `description` | `text` | null 73 %. Turn `''` into null |
| `observed_on` | `date` | local date, null 0.2 % |
| `observed_at` | `timestamptz` | `time_observed_at`, stored in UTC, null 1 % |
| `observed_on_string` | `text` | as typed by the user |
| `observed_time_zone` | `text` | IANA name, e.g. `America/Sao_Paulo` |
| `created_at` | `timestamptz not null` | stored in UTC |
| `latitude` | `double precision` | `geojson.coordinates[1]` (public, possibly obscured) |
| `longitude` | `double precision` | `geojson.coordinates[0]` |
| `positional_accuracy_m` | `integer` | null 36.8 % |
| `public_positional_accuracy_m` | `integer` | ~30,000 when obscured |
| `geoprivacy` | `text` | null / `obscured` / `private` |
| `taxon_geoprivacy` | `text` | null / `open` / `obscured` / `private` |
| `is_obscured` | `boolean not null` | `obscured` |
| `place_guess` | `text` | |
| `license_code` | `text` | null = all rights reserved. Turn `''` into null |
| `is_captive` | `boolean not null` | `captive` |
| `is_mappable` | `boolean not null` | `mappable` |
| `is_spam` | `boolean not null` | `spam` |
| `identifications_count` | `integer not null` | |
| `num_identification_agreements` | `integer not null` | |
| `num_identification_disagreements` | `integer not null` | |
| `comments_count` | `integer not null` | |
| `faves_count` | `integer not null` | |
| `cached_votes_total` | `integer not null` | |
| `owners_identification_from_vision` | `boolean` | null 4.5 % |
| `oauth_application_id` | `integer` | client app; null = web |
| `site_id` | `integer` | |
| `uri` | `text not null` | |
| `is_deleted_in_source` | `boolean not null default false` | set only by a reconciliation sweep (see §4) |
| technical columns | | |

Indexes: `(taxon_id)`, `(user_id)`, `(observed_on)`, `(quality_grade)`, `(source_updated_at)`, `brin (created_at)`, partial `(observation_id) where is_obscured`.

### 2.2 `silver.taxa`

**Grain:** one row per taxon (latest version). **PK:** `taxon_id`.
**Sources:** nested `taxon` in observations and identifications (always available), enriched by `/taxa/{ids}?locale=pt-BR&preferred_place_id=6878` for new taxa and their ancestors.

| Column | Type | Note |
|---|---|---|
| `taxon_id` | `bigint` PK | |
| `name` | `text not null` | scientific name |
| `rank` | `text not null` | species, genus, … |
| `rank_level` | `numeric(5,1) not null` | e.g. 10, 20, 33.5 |
| `parent_id` | `bigint null` FK → taxa (not enforced, load order) | |
| `ancestry` | `text` | `"48460/1/47115/…"` |
| `iconic_taxon_id` | `bigint` | |
| `iconic_taxon_name` | `text` | Insecta, Plantae, Aves… |
| `preferred_common_name_pt_br` | `text` | from calls made with `locale=pt-BR` |
| `english_common_name` | `text` | `/taxa` only |
| `is_active` | `boolean not null` | inactive taxa are kept (old identifications point to them) |
| `is_extinct` | `boolean` | |
| `establishment_means_brazil` | `text` | `/taxa` `establishment_means` where `place.id = 6878` (native / endemic / introduced) |
| `iucn_status` | `text` | global IUCN status from `/taxa` `conservation_statuses` where `authority = 'IUCN Red List'` and `place is null` |
| `observations_count` | `integer` | global count, changes often; for information only |
| `wikipedia_url` | `text` | |
| `is_enriched` | `boolean not null default false` | true once `/taxa` has been called for it |
| `enriched_at` | `timestamptz` | |
| technical columns | | `source_updated_at` = time of the `/taxa` call (taxa have no `updated_at`) |

Indexes: `(parent_id)`, `(rank)`, `(iconic_taxon_id)`, `(name)`.

### 2.3 `silver.taxon_ancestors` – justified

**Grain:** one row per (taxon, ancestor). **PK:** `(taxon_id, ancestor_taxon_id)`.
**Why:** `ancestor_ids` is present in 100 % of nested taxa. Gold needs "observations by family / order / class" without recursive queries on `parent_id`. The table is a flattened closure: Life → … → the taxon itself, with depth. The `/taxa` `ancestors` array gives the ancestors' names, which also seeds `taxa`.

| Column | Type |
|---|---|
| `taxon_id` | `bigint` FK → taxa |
| `ancestor_taxon_id` | `bigint` FK → taxa |
| `depth` | `smallint not null` (0 = root, increasing) |
| `ancestor_rank` | `text` (denormalised for filtering) |
| technical columns | |

Indexes: `(ancestor_taxon_id)`, `(taxon_id, ancestor_rank)`. **Sync:** when a taxon's `ancestry` changes (taxonomy swap), delete and insert that taxon's rows.

### 2.4 `silver.taxon_conservation_statuses` – justified

**Grain:** one row per conservation status record. **PK:** `conservation_status_id` (`conservation_statuses[].id`).
**Why:** threatened species are a core "biodiversity intelligence" question. The nested taxon only has one status chosen for the context (2.8 % coverage). The list mixes authorities and places from other countries, so it has to be stored and filtered.

Columns: `conservation_status_id bigint PK`, `taxon_id bigint FK`, `place_id bigint null FK → places`, `status text`, `iucn smallint`, `authority text`, `geoprivacy text`, `url text`, `source_created_at timestamptz`, technical columns (`source_updated_at` = the record's `updated_at`). Index `(taxon_id)`, `(place_id)`.
**Sync:** when a taxon is re-enriched, replace its set (delete ids that are gone, upsert the others).

### 2.5 `silver.users`

**Grain:** one row per user. **PK:** `user_id`.
**Source:** nested `user` in observations, identifications, comments and annotations.

Columns: `user_id bigint PK`, `login text not null`, `name text` (null 8.3 %), `orcid text`, `user_created_at timestamptz`, `observations_count integer`, `identifications_count integer`, `species_count integer`, `is_suspended boolean`, `is_spam boolean`, `site_id integer`, technical columns. Index `(login)`.
**Privacy:** logins and names are public on iNaturalist, but Gold should only publish aggregates by user, or the login.

### 2.6 `silver.photos`

**Grain:** one row per photo. **PK:** `photo_id`.
**Source:** `photos[]` (same objects as `observation_photos[].photo`).

Columns: `photo_id bigint PK`, `license_code text` (null 27.6 % = all rights reserved), `attribution text not null`, `url_square text not null`, `url_template text` (url with the size token replaced by `{size}`), `host text` (`inaturalist-open-data.s3.amazonaws.com` or `static.inaturalist.org`; this follows the licence), `original_width integer`, `original_height integer`, `is_hidden boolean`, technical columns. Index `(license_code)`.
No photo was shared between observations in the sample, but the schema allows it, so photos are an entity and not observation columns.

### 2.7 `silver.observation_photos` (associative)

**Grain:** one row per (observation, photo) link. **PK:** `observation_photo_id` (`observation_photos[].id`).
Columns: `observation_photo_id bigint PK`, `observation_photo_uuid uuid`, `observation_id bigint not null FK`, `photo_id bigint not null FK`, `position smallint`, technical columns. Unique `(observation_id, photo_id)`. Index `(photo_id)`.

### 2.8 `silver.identifications`

**Grain:** one row per identification. **PK:** `identification_id`.
**Source:** `observations.results[].identifications[]` (not `non_owner_ids`, which is a subset; not the `/identifications` endpoint).

Columns: `identification_id bigint PK`, `identification_uuid uuid`, `observation_id bigint not null FK`, `user_id bigint not null FK`, `taxon_id bigint not null FK`, `previous_observation_taxon_id bigint`, `category text` (`leading` / `improving` / `supporting` / `maverick`), `is_current boolean not null`, `is_own_observation boolean not null`, `is_disagreement boolean` (null 77.7 %), `is_vision boolean`, `is_hidden boolean`, `body text` (null 93.8 %), `created_at timestamptz not null` (UTC), technical columns. Indexes: `(observation_id)`, `(taxon_id)`, `(user_id)`, `(created_at)`.
Withdrawn identifications come back with `current = false` and are kept.

### 2.9 `silver.places`

**Grain:** one row per place. **PK:** `place_id`.
**Source:** `/places/{ids}` for ids seen in `place_ids`, `conservation_statuses[].place` and `projects`.

Columns: `place_id bigint PK`, `place_uuid uuid`, `name text not null`, `display_name text`, `slug text`, `place_type integer` (12 country, 8 state, 9 county/municipality, others), `admin_level smallint` (0 country, 10 state, 20 municipality, null = community place), `ancestor_place_ids bigint[]`, `parent_place_id bigint` (second-to-last ancestor), `bbox_min_lat`, `bbox_min_lon`, `bbox_max_lat`, `bbox_max_lon` (`double precision`, from `bounding_box_geojson`), `bbox_area double precision`, `is_brazil_admin boolean` (`admin_level in (0,10,20)` and 6878 in its ancestors), technical columns. Indexes: `(admin_level)`, `gin (ancestor_place_ids)`.
Polygons (`geometry_geojson`) stay in Bronze unless PostGIS is approved (open decision).

### 2.10 `silver.observation_places` (associative)

**Grain:** one row per (observation, place containing it). **PK:** `(observation_id, place_id)`.
Columns: `observation_id bigint FK`, `place_id bigint FK` (not enforced at load time; places are fetched afterwards), technical columns. Index `(place_id)`.
Volume: 11.3 ids per observation on average → **≈ 65 M rows** for all of Brazil. Gold `dim_location` picks the `admin_level` 10 and 20 rows from this table.

### 2.11 `silver.annotations`

**Grain:** one row per annotation. **PK:** `annotation_uuid` (the API returns **no integer id**).
Columns: `annotation_uuid uuid PK`, `observation_id bigint not null FK`, `user_id bigint FK`, `controlled_attribute_id integer not null`, `controlled_value_id integer not null`, `vote_score integer`, technical columns. Index `(observation_id)`, `(controlled_attribute_id, controlled_value_id)`.
Labels (e.g. attribute 1 = "Life Stage") need `/controlled_terms`, which was not tested in Phase 1. A small `controlled_terms` lookup table can be added later if Gold needs it.

### 2.12 `silver.comments`

**Grain:** one row per comment. **PK:** `comment_id`.
Columns: `comment_id bigint PK`, `comment_uuid uuid`, `observation_id bigint not null FK`, `user_id bigint FK`, `body text`, `created_at timestamptz` (UTC; the source uses mixed offsets), `is_hidden boolean`, technical columns. Index `(observation_id)`.

### 2.13 `silver.projects`

**Grain:** one row per project. **PK:** `project_id`. **Source:** `/projects/{ids}`, for ids seen in `project_observations[].project.id`.
Columns: `project_id bigint PK`, `title text`, `slug text`, `project_type text` (empty string in all 4 samples → null), `place_id bigint`, `is_umbrella boolean`, `source_created_at timestamptz`, technical columns (`source_updated_at` = the project's `updated_at`).

### 2.14 `silver.observation_projects` (associative)

**Grain:** one row per project membership. **PK:** `project_observation_id` (`project_observations[].id`).
Columns: `project_observation_id bigint PK`, `project_observation_uuid uuid`, `observation_id bigint not null FK`, `project_id bigint not null FK`, `added_by_user_id bigint`, technical columns. Unique `(observation_id, project_id)`.
Note: only "traditional" project memberships come in `project_observations`. Collection projects match by their search rules and are not listed per observation.

### 2.15 `silver.sounds`

**Grain:** one row per sound. **PK:** `sound_id`.
Columns: `sound_id bigint PK`, `license_code text`, `attribution text`, `file_url text`, `file_content_type text`, `subtype text`, `native_sound_id text`, `is_hidden boolean`, technical columns.

### 2.16 `silver.observation_sounds` (associative)

**Grain:** one row per (observation, sound) link. **PK:** `(observation_id, sound_id)`.
Columns: `observation_id`, `sound_id`, `observation_sound_id bigint null` (from `observation_sounds[].id` when present), technical columns.
Built from `sounds[]`, which is always present. `observation_sounds` is missing on some pages, so it is used only to fill `observation_sound_id`.

### 2.17 `silver.observation_field_values` – justified, low volume

**Grain:** one row per field value. **PK:** `ofv_id` (`ofvs[].id`).
**Why:** only 0.5 % of observations have values, but projects use them for structured data (e.g. "colour morph"). It costs little and stays relational.
Columns: `ofv_id bigint PK`, `ofv_uuid uuid`, `observation_id bigint not null FK`, `field_id integer not null`, `field_name text`, `value text`, `datatype text`, `user_id bigint`, technical columns. Index `(observation_id)`, `(field_id)`.

### 2.18 Not modelled (kept in Bronze)

`quality_metrics` (2.2 %, only `wild`; can be added later as `observation_quality_metrics`), `votes`, `faves`, `outlinks`, `flags` (empty in 100 %), `tags` (1.3 %), `preferences`, `moderator_actions`.

## 3. Child-sync strategy when a new observation version arrives

An observation in Bronze is a **full snapshot** of the observation and its children. Each Silver load works on one batch (one or more Bronze files) inside **one transaction**:

1. Parse the batch into staging tables (`stg_*`, unlogged, truncated per batch). Within the batch, keep only the newest version per `observation_id` (highest `updated_at`, then latest file).
2. **Shared entities** (`users`, `taxa` from nested data, `photos`, `sounds`): upsert with the conflict rule from §1.1. They are **never deleted** by an observation load, because other observations may reference them.
3. **Parent:** upsert `observations`. Keep the set `S` of `observation_id`s whose incoming version was actually applied (newer or equal `source_updated_at`, different hash).
4. **Children owned by an observation** (`identifications`, `observation_photos`, `observation_places`, `annotations`, `comments`, `observation_projects`, `observation_sounds`, `observation_field_values`), for observations in `S` only:
   - upsert the incoming rows;
   - `DELETE FROM silver.<child> c WHERE c.observation_id IN (S) AND NOT EXISTS (SELECT 1 FROM stg_<child> s WHERE s.pk = c.pk)`.
   That is "replace the child set of each changed observation". It removes photos taken off an observation, deleted comments, removed annotations, place changes after a location edit and so on.
5. An observation whose incoming version is older than Silver is skipped entirely, children included.
6. Commit, then write `metadata.etl_runs` counts (inserted / updated / unchanged / deleted children).

Identifications that were withdrawn are not deleted (they come back with `current = false`). Identifications that were **deleted** at the source disappear from the next snapshot, so step 4 removes them.

## 4. Deleted records – limitation

There is **no public deletion feed**: `/observations/deleted` answered 401 and only lists the authenticated user's own observations. So:

- A deleted observation keeps its last Silver version, with its children, until something marks it.
- `observations.is_deleted_in_source` exists for a future **reconciliation sweep** (`only_id=true`, ~28.9k requests for all of Brazil). Ids not returned are soft-deleted (flag set, children left alone). Gold filters `is_deleted_in_source = false`.
- The same applies to observations that leave the Brazil filter (location edited abroad) and to taxa or places that are deleted.
- Whether and how often to run the sweep is an open decision.

## 5. ER diagram

```mermaid
erDiagram
    users ||--o{ observations : "observes"
    taxa  ||--o{ observations : "taxon_id"
    taxa  ||--o{ observations : "community_taxon_id"
    observations ||--o{ identifications : "has"
    users ||--o{ identifications : "makes"
    taxa  ||--o{ identifications : "proposes"
    observations ||--o{ observation_photos : "has"
    photos ||--o{ observation_photos : "in"
    observations ||--o{ observation_sounds : "has"
    sounds ||--o{ observation_sounds : "in"
    observations ||--o{ observation_places : "located in"
    places ||--o{ observation_places : "contains"
    observations ||--o{ annotations : "has"
    users ||--o{ annotations : "adds"
    observations ||--o{ comments : "has"
    users ||--o{ comments : "writes"
    observations ||--o{ observation_projects : "member of"
    projects ||--o{ observation_projects : "includes"
    observations ||--o{ observation_field_values : "has"
    taxa ||--o{ taxon_ancestors : "taxon_id"
    taxa ||--o{ taxon_ancestors : "ancestor_taxon_id"
    taxa ||--o{ taxon_conservation_statuses : "has"
    places ||--o{ taxon_conservation_statuses : "scope"
    places ||--o{ projects : "place_id"

    observations {
        bigint observation_id PK
        uuid observation_uuid
        bigint user_id FK
        bigint taxon_id FK
        bigint community_taxon_id FK
        text quality_grade
        date observed_on
        timestamptz observed_at
        timestamptz created_at
        double latitude
        double longitude
        boolean is_obscured
        text license_code
        timestamptz source_updated_at
    }
    taxa {
        bigint taxon_id PK
        text name
        text rank
        bigint parent_id
        text preferred_common_name_pt_br
        text establishment_means_brazil
        text iucn_status
    }
    taxon_ancestors {
        bigint taxon_id PK
        bigint ancestor_taxon_id PK
        smallint depth
    }
    taxon_conservation_statuses {
        bigint conservation_status_id PK
        bigint taxon_id FK
        bigint place_id FK
        text status
        text authority
    }
    users {
        bigint user_id PK
        text login
        text name
    }
    identifications {
        bigint identification_id PK
        bigint observation_id FK
        bigint user_id FK
        bigint taxon_id FK
        text category
        boolean is_current
        timestamptz created_at
    }
    photos {
        bigint photo_id PK
        text license_code
        text attribution
        text url_square
    }
    observation_photos {
        bigint observation_photo_id PK
        bigint observation_id FK
        bigint photo_id FK
        smallint position
    }
    sounds {
        bigint sound_id PK
        text license_code
        text file_url
    }
    observation_sounds {
        bigint observation_id PK
        bigint sound_id PK
    }
    places {
        bigint place_id PK
        text name
        integer place_type
        smallint admin_level
        bigint_array ancestor_place_ids
    }
    observation_places {
        bigint observation_id PK
        bigint place_id PK
    }
    annotations {
        uuid annotation_uuid PK
        bigint observation_id FK
        integer controlled_attribute_id
        integer controlled_value_id
    }
    comments {
        bigint comment_id PK
        bigint observation_id FK
        bigint user_id FK
        text body
    }
    projects {
        bigint project_id PK
        text title
        bigint place_id FK
    }
    observation_projects {
        bigint project_observation_id PK
        bigint observation_id FK
        bigint project_id FK
    }
    observation_field_values {
        bigint ofv_id PK
        bigint observation_id FK
        integer field_id
        text value
    }
```

Foreign keys are logical. In the physical DDL, FKs to `taxa`, `places` and `projects` are declared `NOT VALID` / not enforced at load time, because enrichment runs after the observation load; a data-quality check reports orphans instead.

## 6. Metadata schema (preview)

Schema `metadata`, in the same PostgreSQL database.

| Table | Grain / PK | Key columns |
|---|---|---|
| `etl_runs` | one per pipeline run, `run_id uuid` | `pipeline` (`full_load`, `incremental`, `enrich_taxa`, …), `status` (`running`/`success`/`failed`), `started_at`, `finished_at`, `params` (text), `requests_made`, `rows_inserted`, `rows_updated`, `rows_unchanged`, `child_rows_deleted`, `error_message` |
| `watermarks` | one per (pipeline, scope), PK `(pipeline, scope_key)` | `scope_key` (e.g. `created_month=2026-10` or `brazil_incremental`), `last_id bigint`, `watermark_ts timestamptz`, `updated_at`, `run_id` |
| `bronze_files` | one per Bronze object, `file_path text` PK | `run_id`, `endpoint`, `request_params`, `http_status`, `record_count`, `first_id`, `last_id`, `bytes`, `sha256`, `fetched_at`, `silver_loaded_at` (null = not loaded yet) |
| `api_requests` | one per HTTP call, `request_id bigserial` | `run_id`, `url`, `status_code`, `elapsed_ms`, `bytes`, `retry_count`, `requested_at` – also feeds the daily budget counter |
| `data_quality_results` | one per check per run | `run_id`, `check_name`, `table_name`, `status`, `failed_rows`, `details` |
