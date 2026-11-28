// Airflow 3 REST API client (server-side only). Credentials come from .env.local.
// FAB auth manager: POST /auth/token {username, password} -> {access_token} (JWT).

export type DagRun = {
  state: string | null;
  run_type: string | null;
  start_date: string | null;
  end_date: string | null;
};

export type AirflowDag = {
  dag_id: string;
  is_paused: boolean;
  schedule: string | null;
  description: string | null;
  tags: string[];
  next_run: string | null;
  runs: DagRun[]; // most recent first
};

export type AirflowResult = { ok: true; dags: AirflowDag[] } | { ok: false; error: string };

// 127.0.0.1 instead of localhost: Node may resolve localhost to ::1, where Docker does not listen.
const BASE = (process.env.AIRFLOW_URL ?? "http://127.0.0.1:8080").replace(/\/$/, "").replace("//localhost", "//127.0.0.1");

async function token(): Promise<string> {
  const res = await fetch(`${BASE}/auth/token`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ username: process.env.AIRFLOW_USER, password: process.env.AIRFLOW_PASSWORD }),
    cache: "no-store",
    signal: AbortSignal.timeout(5000),
  });
  if (!res.ok) throw new Error(`auth ${res.status}`);
  const body = (await res.json()) as { access_token?: string };
  if (!body.access_token) throw new Error("auth: no token");
  return body.access_token;
}

async function get<T>(path: string, jwt: string): Promise<{ ok: boolean; status: number; body: T | null }> {
  const res = await fetch(`${BASE}${path}`, {
    headers: { Authorization: `Bearer ${jwt}` },
    cache: "no-store",
    signal: AbortSignal.timeout(5000),
  });
  return { ok: res.ok, status: res.status, body: res.ok ? ((await res.json()) as T) : null };
}

type RawDag = {
  dag_id: string;
  is_paused?: boolean;
  timetable_summary?: string | null;
  timetable_description?: string | null;
  description?: string | null;
  tags?: { name: string }[];
  next_dagrun_run_after?: string | null;
  next_dagrun_logical_date?: string | null;
};

async function runsOf(dagId: string, jwt: string): Promise<DagRun[]> {
  const q = `/api/v2/dags/${encodeURIComponent(dagId)}/dagRuns?limit=8`;
  let r = await get<{ dag_runs: DagRun[] }>(`${q}&order_by=-start_date`, jwt);
  if (!r.ok) r = await get<{ dag_runs: DagRun[] }>(q, jwt);
  const runs = r.body?.dag_runs ?? [];
  return [...runs]
    .sort((a, b) => (b.start_date ?? "").localeCompare(a.start_date ?? ""))
    .slice(0, 8)
    .map((x) => ({ state: x.state ?? null, run_type: x.run_type ?? null, start_date: x.start_date ?? null, end_date: x.end_date ?? null }));
}

export async function getAirflowDags(): Promise<AirflowResult> {
  if (!process.env.AIRFLOW_USER || !process.env.AIRFLOW_PASSWORD) {
    return { ok: false, error: "AIRFLOW_USER / AIRFLOW_PASSWORD não configurados no .env.local" };
  }
  try {
    const jwt = await token();
    const r = await get<{ dags: RawDag[] }>("/api/v2/dags?limit=100", jwt);
    if (!r.ok || !r.body) return { ok: false, error: `API do Airflow respondeu ${r.status}` };
    const dags = await Promise.all(
      r.body.dags.map(async (d) => ({
        dag_id: d.dag_id,
        is_paused: Boolean(d.is_paused),
        schedule: d.timetable_summary ?? d.timetable_description ?? null,
        description: d.description ?? null,
        tags: (d.tags ?? []).map((t) => t.name),
        next_run: d.next_dagrun_run_after ?? d.next_dagrun_logical_date ?? null,
        runs: await runsOf(d.dag_id, jwt),
      })),
    );
    return { ok: true, dags: dags.sort((a, b) => a.dag_id.localeCompare(b.dag_id)) };
  } catch (e) {
    return { ok: false, error: e instanceof Error ? e.message : "Airflow indisponível" };
  }
}
