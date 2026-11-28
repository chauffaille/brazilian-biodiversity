import type { Metadata } from "next";
import { getAirflowDags, type AirflowDag } from "@/lib/airflow";
import { ago, bytes, dateTime, num, STATUS_PT, statusKind } from "@/lib/format";
import { getProjectData, type ProjectData } from "@/lib/project";
import { DAGS, DECISIONS, LAYERS, PLATFORM, type LayerCard } from "@/lib/projectContent";

export const dynamic = "force-dynamic";
export const metadata: Metadata = { title: "Projeto de dados · Brazilian Biodiversity" };

const DAG_ORDER = Object.keys(DAGS);
const compact = new Intl.NumberFormat("pt-BR", { notation: "compact", maximumFractionDigits: 0 });

export default async function ProjectPage() {
  const [data, airflow] = await Promise.all([getProjectData(), getAirflowDags()]);

  return (
    <main className="page project">
      <section className="hero project-hero">
        <p className="eyebrow">Projeto de dados</p>
        <h1>Brazilian Biodiversity Intelligence</h1>
        <p className="hero-lede">
          Pipeline de dados ponta a ponta: da API do iNaturalist a um modelo dimensional, em arquitetura medalhão.
        </p>
      </section>

      <section className="psection">
        <h2>Arquitetura</h2>
        <ol className="flow">
          {LAYERS.map((l) => (
            <li key={l.key} className={`flow-step flow-${l.key}`}>
              <h3>{l.name}</h3>
              <p className="flow-role">{l.role}</p>
              <p className="flow-text">{l.text}</p>
              <Metric layer={l} data={data} />
              <ul className="stack-chips">
                {l.stack.map((s) => (
                  <li key={s}>{s}</li>
                ))}
              </ul>
            </li>
          ))}
        </ol>
        <div className="platform">
          <span>Orquestração e infraestrutura</span>
          <ul className="stack-chips">
            {PLATFORM.map((s) => (
              <li key={s}>{s}</li>
            ))}
          </ul>
        </div>
      </section>

      <section className="psection">
        <div className="psection-head">
          <h2>Orquestração</h2>
          <span className={`source-note ${airflow.ok ? "live" : "off"}`}>
            {airflow.ok ? "● Airflow ao vivo" : "○ Última execução registrada"}
          </span>
        </div>
        <DagGrid airflow={airflow} data={data} />
      </section>

      <section className="psection">
        <h2>Decisões de engenharia</h2>
        <div className="decisions">
          {DECISIONS.map((d) => (
            <article key={d.title} className="decision">
              <h3>{d.title}</h3>
              <p>{d.text}</p>
            </article>
          ))}
        </div>
      </section>
    </main>
  );
}

function Metric({ layer, data }: { layer: LayerCard; data: ProjectData }) {
  const t = (schema: string) => data.tables?.find((x) => x.schema === schema);
  let text: string | null = null;
  if (layer.key === "bronze" && data.bronze) text = `${num.format(data.bronze.files)} arquivos · ${bytes(data.bronze.bytes_stored)}`;
  if (layer.key === "silver" || layer.key === "gold") {
    const s = t(layer.key);
    if (s) text = `${s.tables} tabelas · ${compact.format(s.rows)} linhas`;
  }
  if (layer.key === "dq" && data.dq) text = `${data.dq.ok}/${data.dq.total} checks ok`;
  return text ? <p className="flow-metric">{text}</p> : null;
}

function DagGrid({ airflow, data }: { airflow: Awaited<ReturnType<typeof getAirflowDags>>; data: ProjectData }) {
  // Live from the Airflow API; if it is down, fall back to the last run recorded in the metadata schema.
  const live: Map<string, AirflowDag> = new Map(airflow.ok ? airflow.dags.map((d) => [d.dag_id, d]) : []);
  return (
    <div className="dags">
      {DAG_ORDER.map((id) => {
        const meta = DAGS[id];
        const d = live.get(id);
        const metaRun = d ? null : data.dagLast?.find((r) => r.dag_id === id) ?? null;
        const state = d?.runs[0]?.state ?? metaRun?.status ?? null;
        const when = d?.runs[0]?.start_date ?? metaRun?.started_at ?? null;
        const kind = statusKind(state);
        return (
          <article key={id} className="dag">
            <header>
              <span className={`chip-l ${meta.layer.toLowerCase()}`}>{meta.layer}</span>
              <span className={`status st-${kind}`} title={dateTime(when)}>
                {state ? STATUS_PT[state.toLowerCase()] ?? state : "sem execução"}
              </span>
            </header>
            <h3>{meta.title}</h3>
            <code className="dag-id">{id}</code>
            <p className="dag-foot">
              {d ? (d.is_paused ? "Pausada" : "Ativa") + " · " : ""}
              {meta.trigger} · {ago(when)}
            </p>
            {d && d.runs.length > 0 && (
              <div className="runs" aria-label="Execuções recentes">
                {[...d.runs].reverse().map((r, i) => (
                  <span key={i} className={`run st-${statusKind(r.state)}`} title={`${r.state ?? "?"} · ${dateTime(r.start_date)}`} />
                ))}
              </div>
            )}
          </article>
        );
      })}
    </div>
  );
}
