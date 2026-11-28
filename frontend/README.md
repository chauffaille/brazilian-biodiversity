# Frontend – Biodiversidade Brasileira

Next.js app that reads the **Gold** layer (`biodiversity_dw.gold`) and shows a photo mosaic of the
Brazilian iNaturalist records, from kingdom (level 1) down to species (level 7). Clicking a group goes
one level down; clicking a species opens a popup with every openly licensed photo of it.

## Gold tables used

| Table | Use |
|---|---|
| `gold.dim_taxon_node` | The tree: one row per node (kingdom … species), `parent_node_key`, `observations`, `species`, `photos`, best photo (URL, size, licence, credit), IUCN, establishment means. |
| `gold.fact_photos` | All open-licence photos of a species (`species_id`), ordered by `photo_rank_in_species` (the Gold best-photo rule). |
| `gold.fact_observations` + `gold.dim_location` + `gold.dim_observer` | Photo popup context: date, municipality/state, observer, iNaturalist link. |
| `gold.dim_taxon` | Wikipedia link and English name of the current node. |
| `gold.mon_*` views + `pg_stat_all_tables` | `/projeto`: pipeline health, Bronze files, DQ checks, runs, API usage, table sizes (row estimates; Silver itself is not readable by `powerbi_ro`). |

DAG status on `/projeto` comes from the Airflow 3 REST API (`AIRFLOW_URL`, `AIRFLOW_USER`, `AIRFLOW_PASSWORD`
in `.env.local`; `start-frontend.cmd` copies them from `../.env`). When Airflow is down, the page falls back
to the last run of each DAG recorded in the `metadata` schema (via the `mon_*` views).

When a taxon has no ancestor at the direct parent rank, `parent_node_key` is NULL. The app then
attaches it to the nearest ancestor present in the tree (matched by the path columns), so it does not
show up among the kingdoms (`lib/taxa.ts`, `NODES_CTE`).

## Run

Requirements: Node.js 20+ and the Docker stack running (`docker compose up -d` in the repo root).

```bash
cd frontend
cp .env.example .env.local   # set PGPASSWORD = POSTGRES_POWERBI_PASSWORD from ../.env
npm install
npm run dev                  # http://localhost:3000
```

On Windows you can also double-click `start-frontend.cmd`: it creates `.env.local` from `../.env`,
runs `npm install` the first time and starts the dev server.

The app connects as `powerbi_ro` (read-only, Gold only) on `localhost:5433`.

## Routes

- `/` – level 1 (kingdoms)
- `/taxon/<rank>/<taxon_id>` – children of a node, e.g. `/taxon/kingdom/1` → phyla of Animalia
- `/taxon/genus/<id>?especie=<species_id>` – genus page with the species popup open (shareable)
- `/api/species/<species_id>/photos?limit=48&offset=0` – JSON page of photos for the popup
- `/projeto` – portfolio page: architecture with live numbers per layer, Airflow DAG status, pipeline
  health, data-quality results, recent runs and engineering decisions

## Structure

```
app/            pages (server components), API route, error / loading / 404
components/     LevelView (header, breadcrumb, stats), Mosaic (tiles, filter, sort), SpeciesModal (gallery)
lib/db.ts       pg pool
lib/taxa.ts     SQL over the Gold layer
lib/types.ts    shared types and pt-BR labels
lib/project.ts  /projeto queries (Gold marts + mon_* views)
lib/airflow.ts  Airflow REST API client (JWT via /auth/token)
lib/projectContent.ts  static portfolio text (layers, DAGs, decisions)
```

Tile size follows the node's share of records at its level (log scale): the biggest groups get 2×2
tiles, the next ones 2×1 (or 1×2 for portrait photos). Photos are always shown with their credit and
licence (only Creative Commons photos reach Gold).
