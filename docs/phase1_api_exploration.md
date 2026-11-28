# Phase 1 – iNaturalist API v1 exploration

**Project:** Brazilian Biodiversity Intelligence
**Run date:** 2026-11-27 (requests made between 23:29 and 23:33 UTC)
**Script:** `scripts/explore_api.py` (Python 3.12, `requests`)
**Evidence:** `docs/api_samples/` – raw payloads (unchanged bytes), `_headers.json` (status, latency, size and all response headers per request), `_run_meta.json` (parameters chosen at run time) and `_summary.json` (computed profile).
**Status:** done, **pending user validation**.

All numbers below come from this single run. Counts move while you query: `total_results` for Brazil went from 5,776,845 to 5,776,848 over the 4 minutes of the run.

---

## 1. How the run was done

| Item | Value |
|---|---|
| Base URL | `https://api.inaturalist.org/v1` |
| User-Agent | `BrazilianBiodiversityIntelligence/0.1 (data-engineering portfolio; phase-1 API exploration; python-requests)` |
| Throttle | at least 1.5 s between requests (≈ 40 req/min max) |
| Requests | 37 (36 in the main run plus 1 to re-fetch `swagger.json`) |
| Latency | min 0.17 s, median 0.80 s, max 4.80 s (200 old observations, 24 MB) |
| Auth | none (anonymous) |
| Errors seen | 403 (page cap, 2×), 401 (`/observations/deleted`, 2×), 403 Cloudflare challenge on `www.inaturalist.org/pages/*` (2×) |

The `www.inaturalist.org/pages/api+recommended+practices` and `/pages/api+terms` pages answered **403 with a Cloudflare "Just a moment..." challenge** to a scripted client. So the official guidance below is quoted from the API's own OpenAPI document (`/v1/swagger.json`, saved as `api_samples/swagger.json`). Those two HTML pages and `https://www.inaturalist.org/terms` still need to be read in a browser (see open decisions).

---

## 2. Brazil as a place (`/places/6878`)

Sample: `api_samples/places_6878.json`

| Field | Value |
|---|---|
| `id` | 6878 |
| `name` / `display_name` | Brazil / Brazil |
| `slug` | `brazil` |
| `place_type` | 12 (country) |
| `admin_level` | 0 (country) |
| `ancestor_place_ids` | `[97389, 6878]` (97389 = South America) |
| `uuid` | `8f5144b2-df7a-4174-8b25-4d7b4a55953e` |

### States and municipalities for `dim_location`

Each observation has a `place_ids` array (in the sample: min 7, median 11, max 19 ids per observation). It holds **every** place whose polygon contains the point: standard administrative places plus community-made places (biomes, protected areas, project areas, user test polygons…).

Resolving the 100 most frequent ids from the sample with **one** batch call, `/places/{id1,id2,…}` (`api_samples/places_batch_from_obs.json`, 100 requested → 100 returned):

| `place_type` \| `admin_level` | Count | Meaning |
|---|---|---|
| `12 \| 0` | 1 | country (Brazil) |
| `8 \| 10` | 11 | **state**, e.g. 13334 São Paulo, 7302 Minas Gerais, 12591 Distrito Federal |
| `9 \| 20` | 17 | **municipality**, e.g. 25311 São Paulo (`ancestor_place_ids` `[97389, 6878, 13334, 25311]`), 49119 Porto Alegre |
| `admin_level = null` (types 9, 21, 27, 100, 101, 1006, …, or no type at all) | 70 | non-administrative / community places, e.g. 230649 "Cerrado 10 (MapBiomas - IBGE, 2024)", 219470 "PERNAMBUCO, PE - Bioma MATA ATLÂNTICA…", 223549 "Teste de Jardim Botânico Curitiba" |
| `29 \| -10` | 1 | continent (South America) |

**Rule for `dim_location`:** keep the `place_ids` of each observation, resolve them in batches with `/places/{ids}` and pick:

- state = the place with `admin_level = 10` whose `ancestor_place_ids` contains 6878;
- municipality = the place with `admin_level = 20` whose `ancestor_place_ids` contains 6878.

The `ancestor_place_ids` of the municipality also give the state, so the state can be checked against it. Places come back with `geometry_geojson` and `bounding_box_geojson`, which makes the batch large (100 places = 0.99 MB). Places change rarely, so cache them and only fetch ids you have not seen yet.

---

## 3. `/observations?place_id=6878`: volume, paging and ordering

### 3.1 Volume

| Query | `total_results` | Sample |
|---|---|---|
| All Brazil | **5,776,845** (start of run) | `obs_brazil_page1_pp200.json` |
| `quality_grade=research&verifiable=true` | 2,561,625 | `count_verifiable_research.json` |
| `created_d1=2026-10-01&created_d2=2026-10-31` | 129,001 | `count_created_month.json` |
| `d1=2026-10-01&d2=2026-10-31` (observed date) | 114,799 | `count_observed_month.json` |
| `created_d1=created_d2=2026-11-25` (one day) | 4,637 | `count_created_day.json` |
| `geoprivacy=obscured` | 134,326 | `obs_brazil_geoprivacy_obscured.json` |
| `taxon_geoprivacy=obscured` | 104,621 | `obs_brazil_taxon_geoprivacy_obscured.json` |
| `sounds=true` | 44,419 | `obs_brazil_with_sounds.json` |
| `/identifications?place_id=6878` | 12,864,760 | `identifications_brazil.json` |
| `/observations/species_counts?place_id=6878` | 62,024 taxa | `species_counts_brazil.json` |

`per_page=0` returns only `total_results` in about 60 bytes and 0.2 s, which is cheap enough to size windows before loading them.

### 3.2 `per_page`

- `per_page=200` → 200 results.
- `per_page=500` → **no error**: the API silently returns 200 results and echoes `"per_page": 200`. The maximum is 200, and the client must not assume it got what it asked for.

### 3.3 The 10,000-result window cap

| Request | Status | Result |
|---|---|---|
| `per_page=200&page=50` (= 10,000) | 200 | 200 ids |
| `per_page=200&page=51` (= 10,200) | **403** | see body below |
| `per_page=1&page=10000` | 200 | 1 result |
| `per_page=1&page=10001` | **403** | same body |

Error body (`obs_brazil_page51_pp200_cap.json`):

```json
{"error":"Result window is too large, page x size must be less than or equal to [10000]. Please narrow your search, or use a sliding window approach with id_above or id_below params.","status":403}
```

The cap is on `page × per_page ≤ 10,000`, whatever the filters. It returns **403, not 400**, so a client must tell this 403 apart from a real block (look at the `error` text).

### 3.4 Deep paging with `id_above` + `order_by=id&order=asc`

| Request | First / last id | `total_results` |
|---|---|---|
| `order_by=id&order=asc` (page 1) | 759 / 22,480 | 5,776,847 |
| same + `id_above=22480` | 22,491 / 25,611 | 5,776,647 (= total minus the 200 already read) |
| same + `id_above=300000000` | 300,000,179 … | 1,839,234 |

Checks: every id is greater than `id_above`, ids are strictly ascending, and the two pages share **0** ids. `page` stays 1, so the 10k cap never applies. The swagger agrees: the `page` parameter is not supported on large result sets and you should use `per_page` with `id_above`/`id_below`.

**Payload size depends a lot on age.** 200 old observations (ids 759–22,480, created 2008+) weigh **24.5 MB** (≈ 120 KB each, 4.8 identifications on average and up to 17, each with a full nested taxon). 200 recent observations weigh 4.3–6.4 MB (≈ 21–32 KB each).

### 3.5 `order_by=updated_at`

Supported. `order=desc` starts at `2026-11-27T20:30:25-03:00`. `order=asc` starts at `2013-07-26T11:20:19-03:00`. Both orders were strictly monotonic on 50 results.

But `updated_at` is **not a stable sort key for paging**. A record that is updated while you page jumps to the end of an ascending scan, and ties are possible (second resolution). Use it to inspect data, not to paginate.

### 3.6 Duplicates with page-based paging

The three default-order pages (`created_at desc`) were read about 3 s apart. During that time new observations arrived and shifted the pages, so observation **417313596** came back on two pages. Page-based paging over live data is not deterministic. Use `id_above`.

---

## 4. `updated_since` (now − 24 h)

`updated_since=2026-11-26T23:29:50+00:00` (`obs_brazil_updated_since_24h_*.json`)

| Ordering | `total_results` | All `updated_at ≥ since` | Page min / max `updated_at` | Created before `since` |
|---|---|---|---|---|
| default (`created_at desc`) | **11,456** | yes | 19:59:24 / 20:30:30 (‑03:00, 27 Nov) | 0 / 200 (these are the newest observations) |
| `order_by=id&order=asc` | 11,456 | yes | 26 Nov 20:46 / 27 Nov 20:27 | **200 / 200** (oldest created 2011-10-29) |
| `order_by=updated_at&order=asc` | 11,456 | yes | 26 Nov 20:29:50 / 20:49:02 | **167 / 200 (83.5 %)** |

Findings:

- The filter is applied correctly: every returned `updated_at` is at or after `since`. The ISO-8601 value with offset (`+00:00`, sent URL-encoded as `%2B00%3A00`) is accepted.
- The default sort is still `created_at desc`, not `updated_at`, so always set `order_by` yourself.
- **Most records in the window are real updates of older observations.** In the earliest-updated page, 83.5 % were created before `since`. In the `id asc` page all 200 were (created 2011–2026). The payload does not say what changed; new identifications, annotations and votes are the likely causes. Example: observation 759, created 2008-10-05, has `updated_at` 2026-08-21.
- **11,456 > 10,000.** Even one day of updates is over the window cap, so incremental loads must page with `id_above` too.
- At 200 per page, that is about 58 requests per day.

---

## 5. Timestamp formats and time zones

| Field | Example | Format |
|---|---|---|
| `created_at` | `2026-11-27T20:29:46-03:00` | ISO-8601 with the **observation's local offset** |
| `updated_at` | `2026-11-27T20:29:46-03:00`; also `2014-10-19T17:55:07-10:00` | ISO-8601, offset is **not** always Brazil |
| `time_observed_at` | `2026-11-27T13:13:55-03:00` | ISO-8601 with offset; null in 1.0 % |
| `observed_on` | `2026-11-27` | date only; null in 0.2 % |
| `observed_on_string` | `2026-11-27 13:13:55` | free text as typed by the user, no offset |
| `observed_time_zone` / `created_time_zone` | `America/Sao_Paulo` (517/600), `America/Recife` (32), `America/Fortaleza` (20)… | IANA name, 12 distinct values |
| `time_zone_offset` | `-03:00` | text |
| `time_zone` | null in 100 % | deprecated, ignore |
| `identifications[].created_at` | `2026-11-27T23:29:46+00:00` | ISO-8601 in **UTC** |
| `comments[].created_at` | `2026-11-27T15:24:56-08:00`, `2026-11-27T23:08:23+00:00` | the commenter's offset, mixed |
| `user.created_at` | `2019-03-18T19:02:10+00:00` | UTC |
| `*_details` | `{"date","day","month","year","hour","week"}` | pre-split local parts, redundant |

**Rule:** parse every offset-aware value into `timestamptz` and store it in UTC. Keep `observed_on` as a `date` (local calendar date, no conversion) and keep `observed_time_zone` so local time can be rebuilt. Do not use the `*_details` objects.

---

## 6. Rate limits, terms and licences

### 6.1 Response headers (all 37 requests)

- **No** `X-RateLimit-*`, `RateLimit-*` or `Retry-After` header was ever returned. We never got a 429, so its headers are still unknown.
- `Server: nginx` (API) / `cloudflare` (website).
- `Cache-Control: public, max-age=300` on `/observations` searches and `species_counts`. `private, no-cache, no-store, must-revalidate` on `/observations/{id}`. None on `/places`, `/taxa`, `/identifications`, `/projects`. `public, max-age=3600` on `swagger.json`.
- `X-Cache: MISS` and `Age: 0` on every API call except `swagger.json` (`HIT`, `Age: 1540`).
- `ETag` (weak, e.g. `W/"101d6-rd2VW…"`) on all 200s. `Content-Encoding: gzip`. `Access-Control-Allow-Origin: *`.

So the client has to throttle itself; the server gives no budget signal.

### 6.2 Official guidance (quoted from `swagger.json` `info.description`)

- The API is "intended to support application development, not data scraping."
- Throttling: "a max of 100 requests per minute", and they ask clients to keep "to 60 requests per minute or lower" and "under 10,000 requests per day".
- "We will block any use of our API that violates our Terms or Privacy Policy without notice." Blocks can also happen "without notification" when usage hurts performance.
- For pre-generated exports, see `https://www.inaturalist.org/pages/developers`. Open-licensed photos can be bulk-accessed from the AWS Open Dataset (`registry.opendata.aws/inaturalist-open-data`).
- Auth is a JWT from `https://www.inaturalist.org/users/api_token` (OAuth, valid 24 h). Some GETs return hidden coordinates to users allowed to see them.

**Not verified yet (blocked by Cloudflare):** the "API recommended practices" page (media download limits, User-Agent rules, export tool) and the API terms / Terms of Service (commercial use, attribution).

### 6.3 Licences seen in the 600-observation profile

| Object | Distribution |
|---|---|
| Observation `license_code` | `cc-by-nc` 286, `null` 149, `cc-by` 132, `cc0` 28, `""` 5 |
| Photo `license_code` (1,274 photos) | `cc-by-nc` 668, `null` 352, `cc-by` 234, `cc0` 20 |
| Sound `license_code` (30-obs sounds sample) | `cc-by` 14, `cc-by-nc` 10, `null` 6 |

- `null` licence means **all rights reserved**. This matches the hosting domain one to one: all 352 null-licence photos are on `static.inaturalist.org`, and all 922 CC photos are on `inaturalist-open-data.s3.amazonaws.com`. The swagger says the domain reflects the licence and can change when the licence changes.
- Every photo has an `attribution` string, e.g. `(c) <name>, some rights reserved (CC BY)`. Store it and show it wherever a photo is displayed.
- Most content is **non-commercial** (`cc-by-nc`). A portfolio project is fine, but nothing in Gold should republish all-rights-reserved photos or imply commercial reuse.
- We store photo **metadata and URLs only, never image bytes.**

---

## 7. Profile of 600 observations (3 × 200, newest first)

Window: created `2026-11-27T18:55:49-03:00` to `20:29:46-03:00`. 600 rows, 599 distinct ids (1 duplicate caused by page drift), 103 users, 469 taxa, 1,273 distinct photos, 752 identifications. Full per-path statistics are in `_summary.json` → `profile_top_level_fields` / `profile_nested_fields`.

### 7.1 Top-level fields (type, % null, % empty)

| Field | Type | Null % | Empty % | Notes |
|---|---|---|---|---|
| `id` | int | 0 | – | PK; max id in sample 417,318,377 |
| `uuid` | str | 0 | – | |
| `created_at`, `updated_at` | str (ts) | 0 | – | |
| `observed_on` | str (date) | 0.2 | – | |
| `time_observed_at` | str (ts) | 1.0 | – | |
| `quality_grade` | str | 0 | – | `needs_id` 485, `research` 92, `casual` 23 |
| `taxon` | object | **3.3** | – | 20 observations have no taxon |
| `community_taxon_id` | int | **75.7** | – | only set once the community agrees |
| `species_guess` | str | 25.0 | – | |
| `description` | str | **73.2** | 24.3 | |
| `license_code` | str | 24.8 | 0.8 | |
| `geoprivacy` | str | 98.2 | – | `obscured` 11 |
| `taxon_geoprivacy` | str | 82.0 | – | `open` 98, `obscured` 10 |
| `obscured` | bool | 0 | – | true 21 |
| `location` | str `"lat,lon"` | 0 | – | |
| `geojson` | object `{"type":"Point","coordinates":[lon,lat]}` | 0 | – | note the [lon, lat] order |
| `positional_accuracy` | int (m) | **36.8** | – | |
| `public_positional_accuracy` | int (m) | 34.5 | – | |
| `place_guess` | str | 0 | – | free text |
| `place_ids` | int[] | 0 | 0 | len 7–19, median 11 |
| `mappable` | bool | 0 | – | 100 % true |
| `captive` | bool | 0 | – | true 13 |
| `spam` | bool | 0 | – | 100 % false |
| `identifications` | object[] | – | 3.3 | len 0–4, mean 1.25 |
| `non_owner_ids` | object[] | – | 74.8 | **subset of `identifications`** (by others); skip it |
| `ident_taxon_ids` | int[] | – | 3.3 | derived; skip |
| `photos` | object[] | – | 1.7 | len 0–13, mean 2.12 |
| `observation_photos` | object[] | – | 1.7 | same length as `photos` in 100 % of rows |
| `sounds` | object[] | – | 99.8 | |
| `observation_sounds` | object[] | – | – | **key missing in 66.7 %** (present only on page 3) |
| `annotations` | object[] | – | 97.8 | len 0–4 |
| `comments` | object[] | – | 98.5 | `comments_count` is always there |
| `project_observations` | object[] | – | 98.5 | |
| `project_ids`, `project_ids_with(out)_curator_id` | int[] | – | 98.5–99.3 | |
| `ofvs` | object[] | – | 99.5 | observation field values |
| `quality_metrics` | object[] | – | 97.8 | only metric `wild` seen |
| `votes`, `faves`, `outlinks`, `flags` | array | – | **100** | counts are in `cached_votes_total`, `faves_count` |
| `tags` | str[] | – | 98.7 | |
| `reviewed_by` | int[] | – | 3.3 | user ids, skip |
| `preferences` | object | – | – | `{"prefers_community_taxon": null}` |
| `oauth_application_id` | int | 26.8 | – | client app (null = web) |
| `owners_identification_from_vision` | bool | 4.5 | – | |
| `map_scale`, `time_zone` | – | **100** | – | always null, skip |
| counters (`identifications_count`, `comments_count`, `faves_count`, `num_identification_agreements/disagreements`, `cached_votes_total`) | int | 0 | – | |
| `uri` | str | 0 | – | `https://www.inaturalist.org/observations/{id}` |
| `site_id` | int | 0 | – | |

### 7.2 Nested objects

- **`taxon`** (580 rows): `id, name, rank, rank_level, iconic_taxon_id/name, parent_id, ancestry` (text `"48460/1/47115/…"`), `ancestor_ids` (100 %), `is_active, extinct, preferred_common_name` (396/580 = 68 %, English by default), `establishment_means` (74/580), `conservation_status` (16/580), `endemic/native/introduced/threatened` flags, `observations_count, wikipedia_url, default_photo`. Rank distribution: species 247, genus 153, family 54, subfamily 32, order 28, tribe 21, others; 2 rows with rank `stateofmatter` (Life).
- **`user`**: `id, login, name` (null 8.3 %), `created_at, observations_count, identifications_count, species_count, orcid` (2/600), `icon_url, roles, suspended, spam, site_id`.
- **`photos[]`** (1,274): `id, url, license_code` (null 27.6 %), `attribution, original_dimensions {width,height}, hidden, flags, moderator_actions`. **Only the `square` URL is returned** (1,274/1,274). Other sizes are made by swapping the size token (`square|thumb|small|medium|large|original`, same extension). **No photo id appears in more than one observation** in the sample, but the schema allows sharing, so photos still get their own table.
- **`observation_photos[]`**: `id` (association id), `uuid, photo_id, position, photo{…}`. The embedded `photo` is the same object as in `photos[]`.
- **`identifications[]`** (752): `id, uuid, user{…}, taxon{…}` (full taxon with `ancestor_ids`), `taxon_id, category` (`leading` 483, `improving` 151, `supporting` 118, `maverick` not seen), `current` (true 740 / false 12), `own_observation` (true 585), `disagreement` (null 77.7 %), `vision, hidden, spam, body` (null 93.8 %), `previous_observation_taxon_id, created_at` (UTC), `taxon_change` (100 % null), `exemplar_identification`.
- **`annotations[]`** (32): **no integer id, only `uuid`**, `controlled_attribute_id` (1, 17, 22, 9, 12, 36), `controlled_value_id, concatenated_attr_val` (`"1|2"`), `user_id, vote_score, votes[]`. Labels for the attribute/value ids are not in the payload.
- **`comments[]`** (9): `id, uuid, user{…}, body, created_at, hidden, flags`.
- **`project_observations[]`** (9): `id, uuid, project {id}` (id only), `user_id, preferences`. Project details come from `/projects/{ids}`.
- **`sounds[]`**: `id, license_code, attribution, file_url` (`static.inaturalist.org/sounds/2243157.m4a?…`), `file_content_type` (`audio/mp4`), `native_sound_id, subtype, hidden`. **`observation_sounds[]`**: `id, uuid, sound{…}`, no `position`, and the key is sometimes missing.
- **`ofvs[]`** (3): `id, uuid, field_id, name, value, datatype` (`text` only seen), `user_id`.
- **`quality_metrics[]`** (13): `id, metric` (`wild`), `agree, user_id` (null 76.9 %).

---

## 8. Geoprivacy

Sample: `obs_brazil_geoprivacy_obscured.json`, `obs_brazil_taxon_geoprivacy_obscured.json`

| Observation | `geoprivacy` | `taxon_geoprivacy` | `obscured` | Public `location` | `positional_accuracy` | `public_positional_accuracy` |
|---|---|---|---|---|---|---|
| 417318482 (Pterygota, ES) | obscured | null | true | `-20.4323848427,-41.1636329154` | null | 30,472 |
| 417318475 (*Stenopoda spinulosa*, MG) | obscured | null | true | `-21.0815916857,-44.1552593669` | null | 30,415 |
| 417313788 (*Anodorhynchus hyacinthinus*, Cáceres-MT) | null | obscured | true | `-16.3083531569,-57.7429633055` | null | 30,826 |

- For obscured records, `location` and `geojson` are **not the true point**: `public_positional_accuracy` is about 30,000 m (30,298–31,126 seen) and `positional_accuracy` is **null**. (iNaturalist documents this as a random point inside a ~0.2° × 0.2° cell; the ~30 km accuracy is consistent with that, but we did not measure the cell.) No `private_location` key comes back without auth.
- `obscured = (geoprivacy = obscured) OR (taxon_geoprivacy = obscured)` in the sample. 21/600 recent records (3.5 %) are obscured. In Brazil overall, 134,326 records are obscured by the user and 104,621 by the taxon's conservation status (the two sets overlap).
- `geoprivacy = private` records are expected to come back without public coordinates (filter values in the swagger: `obscured, obscured_private, open, private`). **Not verified**: there is no private example in the sample.
- `place_guess` is generalised too (`"Espírito Santo, BR"`), and `place_ids` only lists the larger places.

**Rule:** keep obscured points, but always store `obscured`, `geoprivacy`, `taxon_geoprivacy` and `public_positional_accuracy` with them. Gold must not assign obscured records to a municipality, nor use them for fine-grained hotspot maps. State level is safe.

---

## 9. Complementary endpoints: which ones we really need

| Endpoint | Test | What it adds over the nested data | Decision |
|---|---|---|---|
| `/observations/{id}` (417314264) | 66 KB | only `community_taxon` (object) and `taxon.wikipedia_summary` | **Not needed.** The list already has everything except a redundant object. |
| `/taxa/{id}?locale=pt-BR&preferred_place_id=6878` (43809 *Cavia*) and `/taxa/{30 ids}` batch (30/30 returned, 3.9 MB) | | `ancestors` (full objects, names included), `conservation_statuses` (every authority and place), `establishment_means` with a place, `listed_taxa`, **pt-BR `preferred_common_name`**, `english_common_name`, `children`, `taxon_photos`, `wikipedia_summary` | **Needed**, in batches, for new taxa and their ancestors only. Coverage in the batch: ancestors 30/30, pt-BR common name 13/30, `conservation_statuses` 5/30, `establishment_means` 3/30 (e.g. `introduced`/`endemic` for place 6878). |
| `locale=pt-BR&preferred_place_id=6878` on `/observations` | | nested `taxon.preferred_common_name` comes back in Portuguese (e.g. *Didelphis aurita* → "Gambá-de-orelha-preta", Coleoptera → "Besouros") | **Use it** on every `/observations` call. It gives pt-BR names at no extra cost. |
| `/places/{ids}` (100 ids) | 0.99 MB | name, type, admin level, ancestors, geometry | **Needed** for new place ids only. |
| `/projects/{ids}` (4 ids) | 23 KB | title, slug, type, place, dates | **Needed**, low volume. |
| `/identifications?place_id=6878` | 12.9 M total | same fields as nested, plus the `observation` embedded | **Not needed.** Nested identifications are complete per observation and come with each new observation version. |
| `/observations/species_counts?place_id=6878` | 62,024 taxa | aggregate counts (top: *Sicalis flaveola* 16,342; *Pitangus sulphuratus* 16,130) | **Not for ingestion.** Useful only as a reconciliation check against Gold. |
| `/observations/deleted?since=` | **401 Unauthorized** | | **Not usable** (see §10). |

Nested-taxon coverage in the 600 rows: `ancestor_ids` 100 %, English common name 68 %, `establishment_means` 12.8 %, `conservation_status` 2.8 %. Note that the nested `conservation_status` is one status chosen for the context. The full list (`conservation_statuses`) only comes from `/taxa`. It mixes authorities from other countries, e.g. *Momordica charantia* has an entry from the SANBI South African red list, place 6986. **Filter on `place_id` in (6878, Brazilian states) or `place IS NULL` (global IUCN)** when deriving "threatened in Brazil".

---

## 10. Deletions

`GET /observations/deleted?since=<24h ago>` and `since=<7 days ago>` both returned **401** `{"error":"Unauthorized","status":401}`. The swagger confirms that the endpoint needs auth and returns **only the authenticated user's own** deleted observation ids. So **there is no public deletion feed.**

What this means:

- Observations deleted at the source stay in our Bronze/Silver data forever unless we reconcile. The same goes for removed photos, identifications that were deleted rather than withdrawn (withdrawn ones come back with `current=false`), and observations that leave the Brazil filter because their location was edited.
- Child-level deletions *are* caught when the parent observation is re-ingested (see the child-sync strategy in `silver_data_model.md`).
- Option for later: a periodic **id reconciliation sweep** with `only_id=true` (200 ids = 3.5 KB, 0.4 s per call). A full sweep is about 28,900 requests ≈ 3 days inside the 10k/day budget. Ids we hold that are missing from the sweep get `is_deleted_in_source = true` (soft delete).

---

## 11. Limitations found

1. Hard **10,000-result window** (`page × per_page`), answered as a 403.
2. `per_page` silently capped at 200.
3. No rate-limit headers. Budget is ~60 req/min and 10k req/day, enforced by blocking without notice.
4. **Request budget for a full load:** 5.78 M / 200 = **≈ 28,900 requests ≈ 2.9 days** at 10k/day (research-grade only: 2.56 M → 12,800 requests ≈ 1.3 days). The swagger says the API is not meant for scraping and points large loads to exports.
5. **Volume:** 21–120 KB of JSON per observation, so full Brazil is about **170–700 GB of uncompressed JSON** in Bronze (gzip usually cuts JSON by 8–15×).
6. No public deletion feed.
7. Page-based paging drifts on live data (duplicate 417313596 seen).
8. Timestamps come in mixed offsets.
9. Obscured coordinates (~30 km public accuracy); private ones expected without coordinates (not verified).
10. `observation_sounds` key sometimes missing; annotations have no integer id; only the `square` photo URL comes back.
11. The website guidance pages are behind a Cloudflare challenge for scripts.

---

## 12. Recommended ingestion strategy

### 12.1 Common request rules

- Base query: `place_id=6878&per_page=200&order_by=id&order=asc&locale=pt-BR&preferred_place_id=6878`, paging with `id_above=<last id>`. Never use `page > 1`.
- One request at a time, **≥ 1.0 s between requests (target ≤ 50 req/min)**, and a **daily budget counter (stop at 9,000)** kept in `metadata`.
- Descriptive User-Agent with a contact URL.
- Save each response body unchanged to Bronze before parsing. The file path holds the run id, the window and the last id.

### 12.2 Full (historical) load

1. Split the history into **`created_d1`/`created_d2` windows** (monthly; recent months are about 129k records, early years far fewer). Size each window first with `per_page=0`.
2. In each window, sweep with `id_above` from 0 until a page returns fewer than 200 results. Windows are not needed to get around the cap (`id_above` already does), but they give **restartable, idempotent units**, Bronze partitions, and a way to load a subset (e.g. only the last N years) first.
3. Checkpoint `(window, last_id)` in `metadata.watermarks` after each page is safely in Bronze. A restart resumes from `last_id`.
4. Because of the request budget, run the full load as a background job over several days, newest windows first so Gold is useful early.

### 12.3 Incremental load

1. Read the watermark `W`. Capture `run_started_at` **before** the first request.
2. Query `updated_since = W − overlap` (overlap 2 h by default), with `order_by=id&order=asc` and `id_above` paging. Expect ~11.5k records/day ≈ 58 requests.
3. The overlap and Silver idempotency (upsert keyed on id, applied only if `source_updated_at` is newer, `record_hash` to skip no-ops) absorb records seen twice.
4. When every page succeeds, set `W = run_started_at` (not `max(updated_at)`). This avoids losing records updated during the run behind the `id_above` cursor; the next run's overlap catches them. If a run fails, `W` does not move, and the next run repeats safely.
5. Compare all timestamps in UTC. Send `updated_since` as ISO-8601 with an explicit `+00:00`.

### 12.4 Errors and retries

| Response | Action |
|---|---|
| 200 with fewer results than `per_page` | end of window |
| 403 with body "Result window is too large" | bug in our paging; fail the run, do not retry |
| 403 / 401 otherwise, or an HTML Cloudflare page | possible block; **stop the run** (circuit breaker) and alert; do not hammer |
| 429 | honour `Retry-After` if there is one (none seen), else back off exponentially: 30 s, 60 s, 120 s… up to 15 min, with jitter, max 6 tries |
| 5xx / timeout / connection error | back off exponentially (2, 4, 8, 16, 32 s + jitter), max 5 tries, then fail the run with the checkpoint saved |
| body not JSON, or `results` missing | treat it as a 5xx |

Log every request (url, status, latency, bytes, retry count) to `metadata.api_requests`.

### 12.5 Enrichment loads

After each Silver load, collect **new** `taxon_id`s (observation taxa, identification taxa and their `ancestor_ids`), new `place_id`s and new `project_id`s. Fetch them in batches (`/taxa/{≤30 ids}`, `/places/{≤100 ids}`, `/projects/{ids}`) with the same client and budget. Refresh taxa slowly (e.g. monthly) to pick up conservation-status and name changes.

---

## 13. Decisions (taken at validation, 2026-11-27)

The user validated Phase 1 and the recommended options were adopted:

1. Historical load: research-grade, last 2 years, configurable.
2. Bronze stored as `.json.gz` (original payload, compressed).
3. Deletion sweep deferred to Phase 6.
4. Raw samples git-ignored; only summary/headers/meta committed.
5. No PostGIS: plain latitude/longitude.
6. All-rights-reserved photos excluded from Gold photo outputs.
7. **Still open:** the user has to read the Cloudflare-blocked guidance/terms pages.

### Original open questions

1. **Scope of the historical load:** all 5.78 M Brazilian observations (≈ 2.9 days of requests, up to ~700 GB of raw JSON), or a subset first (research grade 2.56 M, or the last N years, or some states)?
2. **Bronze compression:** store `.json` as is, or `.json.gz` (still JSON, ~10× smaller)?
3. **Deletion handling:** accept the limitation, or schedule a monthly `only_id` reconciliation sweep (~28.9k requests)?
4. **Raw samples in git:** `docs/api_samples/` is 124 MB and contains public user logins and names. The proposed `.gitignore` keeps only `_summary.json`, `_headers.json` and `_run_meta.json`, and the raw files can be regenerated with the script. OK?
5. **PostGIS:** add the PostGIS extension for geometry (points, place polygons), or keep plain `latitude`/`longitude` columns in Silver?
6. **Licences in Gold:** exclude all-rights-reserved photos (`license_code IS NULL`) from any Gold output that shows images?
7. Read the Cloudflare-blocked pages (API recommended practices, API terms, Terms of Service) in a browser and confirm there is no extra constraint, especially on media downloads and on whether a multi-day full load via the API is acceptable versus using the export tool / GBIF.
