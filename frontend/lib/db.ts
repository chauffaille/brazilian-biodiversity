import { Pool, types } from "pg";

// int8 / numeric come back as strings by default. Counts and ids here are far below 2^53.
types.setTypeParser(20, (v) => Number(v)); // int8
types.setTypeParser(1700, (v) => Number(v)); // numeric
types.setTypeParser(1082, (v) => v); // date: keep 'YYYY-MM-DD' (no timezone shift)

const globalForPg = globalThis as unknown as { __bbiPool?: Pool };

export const pool =
  globalForPg.__bbiPool ??
  new Pool({
    host: process.env.PGHOST ?? "localhost",
    port: Number(process.env.PGPORT ?? 5433),
    database: process.env.PGDATABASE ?? "biodiversity_dw",
    user: process.env.PGUSER ?? "powerbi_ro",
    password: process.env.PGPASSWORD,
    max: 5,
    idleTimeoutMillis: 30_000,
  });

// Reuse one pool across hot reloads in dev.
if (process.env.NODE_ENV !== "production") globalForPg.__bbiPool = pool;

export async function query<T>(sql: string, params: unknown[] = []): Promise<T[]> {
  const res = await pool.query(sql, params);
  return res.rows as T[];
}
