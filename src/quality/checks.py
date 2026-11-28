"""Data-quality checks on Silver, evaluated with Great Expectations (GX Core 1.x).

Scope (deliberately NOT repeating what is already enforced):
- PostgreSQL enforces PKs (no duplicate ids), FKs (no orphans), NOT NULLs and coordinate
  ranges (CHECK latitude/longitude). dbt tests cover the Gold star schema.
- GX covers what those cannot: volume vs Bronze, freshness and backlog, Brazil-plausible
  coordinates, quality-grade completeness, temporal consistency, reject ratio and schema-drift
  summaries, all as *recorded* results with a severity.

Severity: `error` = the Silver data must not be published -> Gold is blocked for this run.
`warn` = recorded (and row-level findings sent to metadata.rejected_records), Gold still runs.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional


@dataclass(frozen=True)
class Check:
    name: str
    suite: str
    table: str                          # schema.table the GX asset points at
    severity: str                       # error | warn
    kind: str                           # unexpected_rows | not_null | in_set | row_count_min
    sql: Optional[str] = None           # for unexpected_rows; `{batch}` = the table asset
    column: Optional[str] = None
    values: tuple = ()
    row_level: bool = False             # unexpected rows carry (record_id, file_path, entity)
    description: str = ""
    params: dict = field(default_factory=dict)


# Brazil incl. oceanic islands (Fernando de Noronha -32.4, Trindade -29.3), with a margin
BR_LAT = (-35.0, 6.0)
BR_LON = (-75.0, -28.0)


def build_checks(freshness_hours: int = 48, backlog_hours: int = 2,
                 max_reject_ratio: float = 0.01, min_volume_ratio: float = 0.5,
                 previous_obs_count: Optional[int] = None) -> list[Check]:
    checks = [
        # ---------------------------------------------------------- observations
        Check("observations_quality_grade_not_null", "silver_observations", "silver.observations",
              "error", "not_null", column="quality_grade",
              description="Every observation has a quality grade (the CHECK constraint allows NULL)."),
        Check("observations_quality_grade_in_set", "silver_observations", "silver.observations",
              "error", "in_set", column="quality_grade", values=("research", "needs_id", "casual"),
              description="Allowed quality grades, recorded as a DQ metric for monitoring."),
        Check("observations_coordinates_in_brazil", "silver_observations", "silver.observations",
              "warn", "unexpected_rows", row_level=True,
              sql=f"""select observation_id::text as record_id, source_file_path as file_path,
                         'observations' as entity
                      from {{batch}}
                      where not is_deleted_in_source and latitude is not null
                        and (latitude not between {BR_LAT[0]} and {BR_LAT[1]}
                             or longitude not between {BR_LON[0]} and {BR_LON[1]})""",
              description="Public point inside a Brazil bounding box (place_id filter + obscuring can push points out)."),
        Check("observations_coordinates_pair_complete", "silver_observations", "silver.observations",
              "error", "unexpected_rows", row_level=True,
              sql="""select observation_id::text as record_id, source_file_path as file_path,
                        'observations' as entity
                     from {batch} where (latitude is null) <> (longitude is null)""",
              description="Latitude and longitude are both set or both NULL."),
        Check("observations_observed_not_after_created", "silver_observations", "silver.observations",
              "warn", "unexpected_rows", row_level=True,
              sql="""select observation_id::text as record_id, source_file_path as file_path,
                        'observations' as entity
                     from {batch}
                     where observed_on > (created_at at time zone 'UTC')::date + 1""",
              description="Observed (local date) no later than uploaded (UTC) + 1 day."),
        Check("observations_observed_on_plausible", "silver_observations", "silver.observations",
              "warn", "unexpected_rows", row_level=True,
              sql="""select observation_id::text as record_id, source_file_path as file_path,
                        'observations' as entity
                     from {batch} where observed_on < date '1900-01-01'""",
              description="Observation dates before 1900 are client default-date bugs."),
        Check("observations_freshness", "silver_observations", "silver.observations",
              "warn", "unexpected_rows",
              sql=f"""select max(etl_updated_at)::text as last_write from {{batch}}
                      having max(etl_updated_at) < now() - interval '{freshness_hours} hours'""",
              description=f"Silver written within the last {freshness_hours} h (warn: ingestion may be paused)."),
        Check("observations_volume_vs_bronze", "silver_observations", "silver.observations",
              "error", "unexpected_rows",
              sql=f"""select s.c::text as silver_rows, b.r::text as bronze_records from
                        (select count(*) c from {{batch}}) s,
                        (select coalesce(sum(record_count), 0) r from metadata.ingestion_files
                          where entity = 'observations' and status = 'loaded') b
                      where s.c > b.r or s.c < {min_volume_ratio} * b.r""",
              description=f"Silver observations <= loaded Bronze records and >= {min_volume_ratio:.0%} of them "
                          "(duplicates across full/incremental pages make the ratio < 1)."),
        # ---------------------------------------------------------- identifications
        Check("identifications_not_before_observation", "silver_identifications",
              "silver.identifications", "warn", "unexpected_rows", row_level=True,
              sql="""select i.identification_id::text as record_id, i.source_file_path as file_path,
                        'identifications' as entity
                     from {batch} i join silver.observations o using (observation_id)
                     where i.created_at < o.created_at - interval '1 day'""",
              description="An identification cannot be made (much) before the observation was uploaded."),
        # ---------------------------------------------------------- pipeline / metadata
        Check("bronze_backlog", "pipeline", "metadata.ingestion_files", "warn", "unexpected_rows",
              sql=f"""select file_path from {{batch}} where status = 'pending'
                      and registered_at < now() - interval '{backlog_hours} hours'""",
              description=f"No Bronze file waits more than {backlog_hours} h for Silver."),
        Check("reject_ratio_last_24h", "pipeline", "metadata.processing_runs", "error",
              "unexpected_rows",
              sql=f"""select sum(rows_rejected)::text as rejected, sum(records_read)::text as read
                      from {{batch}} where status = 'success'
                        and finished_at > now() - interval '24 hours'
                      having sum(records_read) > 0
                         and sum(rows_rejected)::numeric / sum(records_read) > {max_reject_ratio}""",
              description=f"Rejected records <= {max_reject_ratio:.0%} of records read in the last 24 h."),
        Check("schema_drift_unexpected_7d", "pipeline", "metadata.schema_drift", "warn",
              "unexpected_rows",
              sql="""select entity || '.' || field_path as field from {batch}
                     where drift_type = 'unexpected' and detected_at > now() - interval '7 days'
                     group by 1""",
              description="New source fields seen in the last 7 days (review the schemas)."),
        Check("schema_drift_missing_7d", "pipeline", "metadata.schema_drift", "warn",
              "unexpected_rows",
              sql="""select entity || '.' || field_path as field from {batch}
                     where drift_type = 'missing' and detected_at > now() - interval '7 days'
                     group by 1""",
              description="Declared fields absent from whole batches in the last 7 days."),
    ]
    if previous_obs_count:
        checks.append(Check(
            "observations_no_volume_drop", "silver_observations", "silver.observations", "warn",
            "row_count_min", params={"min_value": int(previous_obs_count * 0.95)},
            description="Row count did not drop more than 5% since the previous DQ run."))
    return checks
