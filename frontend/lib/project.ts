// Portfolio page data: a few live numbers from the Gold layer. Server-side only.
// Every query is isolated: one failing view never breaks the page.
import { query } from "./db";

async function safe<T>(p: Promise<T>): Promise<T | null> {
  try {
    return await p;
  } catch (e) {
    console.error("project query failed:", e instanceof Error ? e.message : e);
    return null;
  }
}

export type DagLast = { dag_id: string; status: string; started_at: Date | null };

export async function getProjectData() {
  const [bronze, tables, dq, dagLast] = await Promise.all([
    safe(
      query<{ files: number; bytes_stored: number }>(
        `select coalesce(sum(files), 0) as files, coalesce(sum(bytes_stored), 0) as bytes_stored
         from gold.mon_bronze_files_daily`,
      ).then((r) => r[0] ?? null),
    ),
    // Row estimates from the statistics catalog (Silver itself is not readable by this role).
    safe(
      query<{ schema: string; tables: number; rows: number }>(`
        select n.nspname as schema, count(*) as tables,
               sum(greatest(coalesce(s.n_live_tup, 0), c.reltuples::bigint, 0)) as rows
        from pg_class c
        join pg_namespace n on n.oid = c.relnamespace
        left join pg_stat_all_tables s on s.relid = c.oid
        where n.nspname in ('silver', 'gold') and c.relkind in ('r', 'p', 'm')
        group by 1`),
    ),
    safe(
      query<{ ok: number; total: number }>(
        "select count(*) filter (where success) as ok, count(*) as total from gold.mon_data_quality",
      ).then((r) => r[0] ?? null),
    ),
    // Last run per DAG from the metadata schema (fallback when the Airflow API is not reachable).
    // Runs started from the CLI have no airflow_dag_id, so they are mapped by pipeline.
    safe(
      query<DagLast>(`
        select distinct on (dag_id) dag_id, status, started_at from (
          select coalesce(airflow_dag_id, case when pipeline like 'observations%' then 'dag_ingest_observations'
                                               else 'dag_ingest_reference_data' end) as dag_id, status, started_at
          from gold.mon_ingestion_runs
          union all
          select coalesce(airflow_dag_id, 'dag_bronze_to_silver'), status, started_at from gold.mon_processing_runs
          union all
          select 'dag_silver_to_gold', status, started_at from gold.mon_transformation_runs
          union all
          select 'dag_data_quality', case when bool_and(coalesce(run_gate_passed, true)) then 'success' else 'failed' end,
                 max(checked_at)
          from gold.mon_data_quality group by dq_run_id
          union all
          select 'dag_deletion_sweep', status, started_at from gold.mon_deletion_checks
        ) r
        order by dag_id, started_at desc nulls last`),
    ),
  ]);
  return { bronze, tables, dq, dagLast };
}

export type ProjectData = Awaited<ReturnType<typeof getProjectData>>;
