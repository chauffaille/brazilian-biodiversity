# Phase 5 – Silver → Gold with dbt Core (star schema)

**Status:** done, **pending user validation** (2026-11-28).
**Stack:** dbt-core 1.12.7 + dbt-postgres 1.11.0 (venv inside the Airflow image), dbt_utils 1.4.1, connecting as `dbt_user`.

## 1. Project layout (`dbt/`)

| Folder | Content | Materialisation / schema |
|---|---|---|
| `models/staging/_sources.yml` | sources `silver.*` (freshness on `etl_updated_at`: warn 26 h, error 72 h) and `metadata.*` | – |
| `models/staging/` | 10 thin `stg_*` views (renames, a few derived columns, no re-cleaning) | view, `gold_stg` |
| `models/intermediate/` | `int_observation_admin_places`, `int_taxon_lineage`, `int_observation_media`, `int_observation_changes` | view, `gold_stg` |
| `snapshots/snapshots.yml` | `snap_taxa`, `snap_observation_quality` (SCD2, check strategy) | `gold_snapshots` |
| `seeds/` | `quality_grades.csv`, `brazil_states.csv` (27 UFs, region, IBGE code) | table, `gold` |
| `models/marts/core/` | dims, bridge, facts | table / incremental, `gold` |
| `models/marts/aggregates/` | 3 aggregates for Power BI | table, `gold` |
| `models/marts/monitoring/` | 8 `mon_*` views over `metadata` | view, `gold` |
| `tests/` | generic `coordinates_in_range`, 4 singular tests | – |
| `macros/generate_schema_name.sql` | use the configured schema name as-is | – |
| `scripts/run_dbt.py` | runs dbt steps and records them in `metadata.transformation_runs` | – |

**New SQL migrations:**
- `sql/gold/001_gold_schemas.sql`: creates `gold_stg` and `gold_snapshots` (owned by `dw_owner`, USAGE+CREATE for `dbt_user`, nothing for PUBLIC or `powerbi_ro`) and `GRANT TEMPORARY` to `dbt_user`.
- `sql/metadata/004_transformation_runs.sql`: the `transformation_runs` control table.

Every model and every one of the 317 Gold columns has a description (`persist_docs` writes them as Postgres comments). `dbt docs generate` builds the catalog.

## 2. Star schema

```mermaid
erDiagram
    dim_date ||--o{ fact_observations : "observed_date_key / created_date_key"
    dim_taxon ||--o{ fact_observations : taxon_key
    dim_observer ||--o{ fact_observations : observer_key
    dim_location ||--o{ fact_observations : location_key
    dim_quality_grade ||--o{ fact_observations : quality_grade_key
    fact_observations ||--o{ fact_identifications : observation_id
    dim_taxon ||--o{ fact_identifications : taxon_key
    dim_observer ||--o{ fact_identifications : identifier_key
    dim_date ||--o{ fact_identifications : created_date_key
    fact_observations ||--o{ bridge_observation_place : observation_id
    fact_observations ||--o{ fact_observation_quality_history : observation_id
    dim_taxon ||--o{ dim_taxon_history : taxon_key
    dim_taxon ||--o{ agg_species_observations : taxon_key
    dim_location ||--|| agg_geographic_observations : location_key
    dim_date ||--o{ agg_daily_observations : observed_date_key

    fact_observations {
        bigint observation_id PK
        text taxon_key FK
        text observer_key FK
        text location_key FK
        text quality_grade_key FK
        int observed_date_key FK
        int created_date_key FK
        double latitude "public"
        double longitude "public"
        int public_positional_accuracy_m
        boolean is_obscured
        int photo_count
        text cover_photo_url "open licence only"
    }
    fact_identifications {
        bigint identification_id PK
        bigint observation_id FK
        text taxon_key FK
        text identifier_key FK
        text category
        boolean matches_observation_taxon
    }
    dim_taxon {
        text taxon_key PK
        bigint taxon_id
        text scientific_name
        text common_name_pt_br
        text family_name
        text iucn_status
    }
    dim_location {
        text location_key PK
        text state_code
        text municipality_name
    }
```

## 3. Grain table

| Model | Grain | Keys | Materialisation |
|---|---|---|---|
| `fact_observations` | 1 row per observation | PK `observation_id`; FKs `taxon_key`, `observer_key`, `location_key`, `quality_grade_key`, `observed_date_key`, `created_date_key` | incremental **merge** on `observation_id` |
| `fact_identifications` | 1 row per identification | PK `identification_id`; FKs `observation_id`, `taxon_key`, `identifier_key`, `created_date_key` | incremental **delete+insert** on `observation_id` (identifications removed in Silver disappear too) |
| `fact_observation_quality_history` | 1 row per recorded version of an observation's quality grade / taxon | `quality_version_key` | table over `snap_observation_quality` |
| `dim_taxon` | 1 row per taxon (current version, type 1) | `taxon_key` = md5(taxon_id), `taxon_id` | table over `snap_taxa` |
| `dim_taxon_history` | 1 row per taxon version (SCD2) | `taxon_version_key` = dbt_scd_id | table |
| `dim_observer` | 1 row per user (observers and identifiers) | `observer_key` = md5(user_id), `user_id` | table |
| `dim_location` | 1 row per (state, municipality) combination; state-only rows; "Unknown" | `location_key` = md5(state_place_id, municipality_place_id) | table |
| `dim_date` | 1 row per day, 1800-01-01 … today + 1 year | `date_key` YYYYMMDD | table |
| `dim_quality_grade` | 3 rows | `quality_grade_key` | table (from seed) |
| `bridge_observation_place` | 1 row per (observation, containing place) | (`observation_id`, `place_id`) | table |
| `agg_daily_observations` | (observed date, state, quality grade, iconic group) | composite | table |
| `agg_species_observations` | 1 row per species | `species_taxon_id` | table |
| `agg_geographic_observations` | 1 row per `dim_location` row | `location_key` | table |
| `fact_photos` | 1 row per (observation, openly licensed photo) | (`photo_id`, `observation_id`) | table (added for the Power BI photo mosaic) |
| `dim_taxon_node` | 1 row per taxonomic node (kingdom … species) with observations | `node_key` = rank:taxon_id | table (added for the Power BI navigation) |
| `mon_*` (8) | see §6 | – | views |

Natural keys (`observation_id`, `taxon_id`, `user_id`, `place_id`s) are kept next to the md5 surrogate keys. Indexes are declared with the dbt-postgres `indexes` config (dbt creates them after each build), e.g. unique `observation_id`, `taxon_key`, `observer_key`, `location_key`, `observed_date_key`.

## 4. Decisions

| Topic | Decision | Why |
|---|---|---|
| `dim_taxon` SCD | **Both**: `snap_taxa` (SCD2, check strategy on name, rank, parent, ancestry, iconic group, active/extinct, pt-BR name, IUCN, establishment means, stub) → `dim_taxon_history`; `dim_taxon` = current version (type 1) | Taxonomy changes (renames, swaps, inactivations) and conservation statuses change. Reporting is almost always "as of today", so facts join the type-1 dim. The history is kept for audit and for "what was the status when" questions. |
| Location and obscured points | `dim_location` holds administrative units only. Facts expose only the **public** lat/lon plus `public_positional_accuracy_m` and `is_obscured`. **Obscured observations are assigned to the state only** (municipality NULL) | The public point of an obscured observation is randomised about 30 km away (Phase 1). Placing it in a municipality would be wrong, and would leak a precision iNaturalist hides on purpose. Verified: 595 obscured, 0 with a municipality. |
| State → UF / region | `brazil_states` seed joined by state name | iNaturalist places carry no UF code. All 27 states matched. |
| `dim_species` | **Not created** | `dim_taxon` already has `is_species_or_below`, `species_id` and the lineage. A separate dim would duplicate it. |
| `agg_species_observations` | **Created** | Species-catalog page: counts, observers, states, conservation status and a cover photo per species. Distinct counts and "best photo" selection are awkward in DAX. |
| Photos in Gold | Only openly licensed photos are exposed (`cover_photo_url`); all-rights-reserved photos are counted but never shown | Phase 1 decision 6. Enforced by test `assert_no_all_rights_reserved_photos_in_gold`. |
| `fact_photos` / `dim_taxon_node` | **Created** (Power BI phase) | The report navigates the tree of life with one photo per node and shows every open-licence photo of a species with its real aspect ratio. **Best-photo rule** (deterministic): research-grade observation first → most faves → most identification agreements → largest resolution (width × height) → lowest `photo_id`. Path columns (`kingdom_name` … `species_name`, deeper ranks NULL) let a filter on one rank select its subtree. All-rights-reserved photos are excluded. |
| `agg_daily_observations` | **Created** | Overview page trends (additive measures). It is the right grain once the 1.1 M historical load arrives. |
| `agg_geographic_observations` | **Created** | Geographic page: species richness and observers per state/municipality. These distinct counts cannot be summed from daily rows. |
| `fact_observation_quality_history` | **Created** from `snap_observation_quality` | Quality page: grade transitions (needs_id → research) and time to research grade. **History starts at the first dbt run**: Silver keeps only the latest version. |
| Monitoring | 8 `mon_*` **views in `gold`** over `metadata` | `powerbi_ro` may read `gold` only. Views run with their owner's (`dbt_user`) rights, so `powerbi_ro` needs no access to `metadata`. A dedicated schema would need CREATE on the database for `dbt_user`. |
| Staging / intermediate / snapshots | Schemas `gold_stg` and `gold_snapshots`, invisible to `powerbi_ro` | Keeps Power BI's object list to the 23 consumable relations. |
| Orchestration | (Since Phase 6 the trigger is the `observations_validated` asset, emitted by the quality gate.) `dag_silver_to_gold` is **Asset-scheduled** on `postgres://postgres:5432/biodiversity_dw/silver/observations`, which `dag_bronze_to_silver` declares as an outlet | Runs after every successful Silver load. No sensor occupying one of the 4 LocalExecutor slots, no coupling of schedules / logical dates, and both DAGs stay independently triggerable. |

## 5. Tests

**103 data tests:**
- `unique` / `not_null` on every key;
- `relationships` from facts / aggregates to every dimension;
- `accepted_values` on quality grade and identification category;
- `dbt_utils.unique_combination_of_columns` on composite grains.

**Custom tests:**
- generic `coordinates_in_range`, used on fact coordinates, on the municipality centres, and (as a warning) against a Brazil bounding box;
- `assert_observed_on_not_after_created`: observed_on ≤ created_at (UTC date) + 1 day;
- `assert_no_all_rights_reserved_photos_in_gold`;
- `assert_fact_matches_silver`: every live Silver observation is in the fact table, and nothing extra;
- `assert_plausible_observed_on` (warning).

**Source freshness:** 7 Silver sources checked.

The first trial build found real data: **5 research-grade observations with `observed_on = 1899-11-29`** (a client default-date bug; ids 416669246, 416669519, 416670092, 416725822, 416726053). `dim_date` now starts at 1800-01-01, so the relationship test holds. `assert_plausible_observed_on` warns about them.

## 6. Real runs (2026-11-28, via Airflow `dag_silver_to_gold`)

| Run | Steps | Result | Duration |
|---|---|---|---|
| `gold_build1_full_refresh` (2 attempts) | deps, seed, snapshot… | **failed**: `permission denied to create temporary tables` in the snapshot step (the 2nd snapshot run uses temp tables) → fixed with `GRANT TEMPORARY … TO dbt_user` in the migration and the init script | 27–29 s each |
| `gold_build1_full_refresh_v2` | deps, seed, snapshot, run --full-refresh, test, source freshness | **success**: 35 models, 2 snapshots, **102 tests pass, 1 warn, 0 fail**, freshness 7/7 pass | 65.1 s |
| `gold_build2_incremental` | same, incremental | **success**: same counts | 68.1 s |

**Idempotency:**
- After build #2, all 15 Gold / snapshot relations have **identical row counts and identical content md5** (`string_agg` of every row, ordered by key).
- Snapshots gained no versions (`snap_taxa` 11,710 rows, `snap_observation_quality` 16,171).
- Because all current Silver data was written within the 2 h look-back window, the incremental run re-merged the same rows (`MERGE 16171`, `INSERT 0 41068`) without changing anything.
- With the look-back set to 0 the same incremental models are a strict no-op: `MERGE 0` / `INSERT 0 0`.

**Rows per Gold model:**

| Model | Rows |
|---|---|
| fact_observations | 16,171 |
| fact_identifications | 41,068 |
| fact_observation_quality_history | 16,171 |
| bridge_observation_place | 179,510 |
| dim_taxon / dim_taxon_history | 11,710 / 11,710 |
| dim_observer | 5,313 |
| dim_location | 1,356 (27 state-only rows; all 27 states mapped to a UF) |
| dim_date | 83,241 |
| dim_quality_grade | 3 |
| agg_daily_observations | 6,556 |
| agg_species_observations | 3,747 |
| agg_geographic_observations | 1,356 |
| mon_* views | 8 (e.g. `mon_pipeline_health`: 353 files loaded, 0 rejects) |

Gold plus snapshots take 97 MB on disk.

**Content checks:**
- 595 obscured observations, 0 with a municipality.
- 12,629 observations have an openly licensed cover photo, and 3,453 have only all-rights-reserved photos (not exposed).
- Top species: *Micrurus corallinus* (Coral-de-Colar-Branco, 220 observations), *Turdus rufiventris* (Sabiá-laranjeira, 117).

**Memory** (`docker stats` every 3 s during the builds): total peak **2.36 GiB**, scheduler (dbt runs inside it) 850 MiB of 1,280, postgres 425 of 512 MiB. Idle afterwards: about 2.0 GiB.

**`powerbi_ro` check** (logged in as `powerbi_ro`):
- It **can** SELECT all 15 Gold tables and all 8 Gold views, e.g. `fact_observations` 16,171 rows and `mon_pipeline_health` 353 files / 0 rejects.
- It **cannot** use `gold_stg`, `gold_snapshots`, `silver`, `metadata` or `staging` (`permission denied for schema …` each time), nor create in `gold`.

## 7. Data dictionary (draft)

Every column is described in the dbt YAML (`models/marts/**/_*.yml`) and in Postgres comments. Key measures:

| Column | Model | Meaning |
|---|---|---|
| `is_research_grade` | fact_observations | quality grade = research |
| `latitude`, `longitude`, `public_positional_accuracy_m` | fact_observations | **public** point; for obscured observations a randomised point about 30 km from the real one |
| `is_obscured` | fact_observations | public point ≠ true point (user or taxon geoprivacy) |
| `open_license_photo_count`, `cover_photo_url` | fact_observations | CC/CC0 photos only; all-rights-reserved photos are never exposed |
| `days_to_upload` | fact_observations | UTC upload date − local observation date |
| `matches_observation_taxon` | fact_identifications | the identification agrees with the observation's current taxon |
| `hours_after_observation_created` | fact_identifications | identification latency |
| `is_threatened_iucn`, `brazil_status` | dim_taxon | IUCN VU/EN/CR/EW/EX; most severe Brazilian (national/state) status |
| `research_species` | agg_geographic_observations | species richness among research-grade observations |
| `cover_photo_*` | agg_species_observations | most-faved openly licensed photo of the species |

## 8. Limitations

- **Child deletions and the incremental facts.** Incremental change detection uses the latest Silver `etl_updated_at` of an observation or its children. A child deletion alone (e.g. a photo removed while nothing else changed) is only caught if the observation row itself changes. Mitigation: periodic `full_refresh` (DAG param) or including `source_updated_at` in the Silver observation hash (Phase 6 candidate).
- **Deleted observations** (`is_deleted_in_source`) are filtered in staging, but incremental facts do not remove rows that were already loaded. This becomes relevant once the Phase 6 deletion sweep exists.
- **Quality history** only accumulates from now on.
- **Projects** (all stubs) are not modelled in Gold yet; there is no project reference ingestion.
- **The 2 h look-back** makes every incremental run re-merge the last 2 h of changes. Cheap now, and still bounded at full scale.
- The 5 observations dated 1899-11-29 are kept, with a warning.

## 9. How to run

```powershell
# whole pipeline step (records metadata.transformation_runs)
docker compose exec airflow-scheduler python /opt/airflow/dbt/scripts/run_dbt.py
# plain dbt inside the container
docker compose exec airflow-scheduler bash -c 'cd $DBT_PROJECT_DIR && $DBT_BIN build'
docker compose exec airflow-scheduler bash -c 'cd $DBT_PROJECT_DIR && $DBT_BIN docs generate'
# DAG (paused at creation; asset-triggered after dag_bronze_to_silver when unpaused)
docker compose exec airflow-scheduler airflow dags trigger dag_silver_to_gold -c '{"full_refresh": false}'
```

To connect Power BI, use PostgreSQL `localhost:5433`, database `biodiversity_dw`, user `powerbi_ro` (password in `.env` as `POSTGRES_POWERBI_PASSWORD`), schema `gold`.
