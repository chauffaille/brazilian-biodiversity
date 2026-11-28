// Formatting helpers for server-rendered pages (pt-BR, São Paulo time).
const TZ = "America/Sao_Paulo";

export const num = new Intl.NumberFormat("pt-BR");

export function toDate(v: Date | string | null | undefined): Date | null {
  if (!v) return null;
  const d = v instanceof Date ? v : new Date(v);
  return Number.isNaN(d.getTime()) ? null : d;
}

export function dateTime(v: Date | string | null | undefined) {
  const d = toDate(v);
  return d
    ? d.toLocaleString("pt-BR", { timeZone: TZ, day: "2-digit", month: "2-digit", year: "numeric", hour: "2-digit", minute: "2-digit" })
    : "—";
}

export function ago(v: Date | string | null | undefined) {
  const d = toDate(v);
  if (!d) return "—";
  const s = Math.round((Date.now() - d.getTime()) / 1000);
  if (s < 0) return `em ${humanSpan(-s)}`;
  return `há ${humanSpan(s)}`;
}

function humanSpan(s: number) {
  if (s < 90) return `${s} s`;
  const m = Math.round(s / 60);
  if (m < 90) return `${m} min`;
  const h = Math.round(m / 60);
  if (h < 48) return `${h} h`;
  return `${Math.round(h / 24)} dias`;
}

export function bytes(n: number | null | undefined) {
  if (n == null) return "—";
  const u = ["B", "KB", "MB", "GB", "TB"];
  let i = 0;
  let v = n;
  while (v >= 1024 && i < u.length - 1) {
    v /= 1024;
    i++;
  }
  return `${v.toLocaleString("pt-BR", { maximumFractionDigits: v < 10 ? 1 : 0 })} ${u[i]}`;
}

export function duration(s: number | null | undefined) {
  if (s == null) return "—";
  if (s < 60) return `${s.toLocaleString("pt-BR", { maximumFractionDigits: 1 })} s`;
  const m = Math.floor(s / 60);
  return `${m} min ${Math.round(s % 60)} s`;
}

/** Normalised run status for colour coding. */
export function statusKind(s: string | null | undefined): "ok" | "fail" | "run" | "wait" | "idle" {
  const v = (s ?? "").toLowerCase();
  if (["success", "ok", "passed", "pass"].includes(v)) return "ok";
  if (["failed", "failure", "error", "upstream_failed"].includes(v)) return "fail";
  if (["running", "restarting"].includes(v)) return "run";
  if (["queued", "scheduled", "pending", "deferred", "up_for_retry"].includes(v)) return "wait";
  return "idle";
}

export const STATUS_PT: Record<string, string> = {
  success: "sucesso",
  failed: "falhou",
  running: "rodando",
  queued: "na fila",
  scheduled: "agendada",
  pending: "pendente",
  upstream_failed: "falha anterior",
  skipped: "pulada",
};
