"""
Phase 1 - iNaturalist API v1 exploration for the Brazilian Biodiversity Intelligence project.

Makes a small, polite number of REAL requests (~35) to https://api.inaturalist.org/v1,
stores the raw payloads unchanged under docs/api_samples/, records the response headers
in docs/api_samples/_headers.json and computes docs/api_samples/_summary.json.

Usage:
    python scripts/explore_api.py            # fetch + analyze
    python scripts/explore_api.py fetch      # only fetch
    python scripts/explore_api.py analyze    # only (re)compute _summary.json from saved samples

Only the Python standard library + `requests` are used.
"""
from __future__ import annotations

import json
import statistics
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

BASE_URL = "https://api.inaturalist.org/v1"
WEB_URL = "https://www.inaturalist.org"
BRAZIL_PLACE_ID = 6878
USER_AGENT = (
    "BrazilianBiodiversityIntelligence/0.1 (data-engineering portfolio; "
    "phase-1 API exploration; python-requests)"
)
MIN_INTERVAL_S = 1.5  # recommended max is ~60 req/min; stay well below
TIMEOUT_S = 60

ROOT = Path(__file__).resolve().parents[1]
SAMPLES = ROOT / "docs" / "api_samples"

_session = requests.Session()
_session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
_last_call = 0.0
_headers_log: list[dict] = []


# --------------------------------------------------------------------------- fetch
def call(name: str, path: str, params: dict | None = None, base: str = BASE_URL,
         ext: str = "json") -> requests.Response:
    """GET base+path, save the raw body unchanged to docs/api_samples/<name>.<ext>."""
    global _last_call
    wait = MIN_INTERVAL_S - (time.monotonic() - _last_call)
    if wait > 0:
        time.sleep(wait)
    started = datetime.now(timezone.utc)
    t0 = time.monotonic()
    resp = _session.get(base + path, params=params, timeout=TIMEOUT_S)
    _last_call = time.monotonic()
    elapsed = round(_last_call - t0, 3)
    out = SAMPLES / f"{name}.{ext}"
    out.write_bytes(resp.content)  # unchanged payload
    _headers_log.append({
        "name": name,
        "requested_at_utc": started.isoformat(),
        "url": resp.url,
        "status_code": resp.status_code,
        "elapsed_s": elapsed,
        "bytes": len(resp.content),
        "headers": dict(resp.headers),
    })
    print(f"[{resp.status_code}] {elapsed:6.2f}s {len(resp.content):>9} B  {name}  {resp.url}")
    return resp


def js(resp: requests.Response) -> dict:
    try:
        return resp.json()
    except ValueError:
        return {}


def fetch() -> None:
    SAMPLES.mkdir(parents=True, exist_ok=True)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    since_24h = (now - timedelta(hours=24)).isoformat()
    meta = {"run_started_utc": now.isoformat(), "updated_since_24h": since_24h}

    obs = "/observations"
    bra = {"place_id": BRAZIL_PLACE_ID}

    # 1. Brazil place
    call("places_6878", f"/places/{BRAZIL_PLACE_ID}")

    # 2. Profiling pages (default order = created_at desc), 3 x 200
    profile_pages = []
    for p in (1, 2, 3):
        r = call(f"obs_brazil_page{p}_pp200", obs, {**bra, "per_page": 200, "page": p})
        profile_pages.append(js(r))

    # 3. per_page=500 -> how many come back?
    call("obs_brazil_pp500", obs, {**bra, "per_page": 500, "page": 1})

    # 4. 10k cap
    call("obs_brazil_page51_pp200_cap", obs, {**bra, "per_page": 200, "page": 51})
    call("obs_brazil_page50_pp200", obs, {**bra, "per_page": 200, "page": 50, "only_id": "true"})
    call("obs_brazil_page10000_pp1", obs, {**bra, "per_page": 1, "page": 10000})
    call("obs_brazil_page10001_pp1_cap", obs, {**bra, "per_page": 1, "page": 10001})

    # 5. Deep paging with id_above + order_by=id asc
    r = call("obs_brazil_idasc_p1", obs, {**bra, "per_page": 200, "order_by": "id", "order": "asc"})
    res = js(r).get("results", [])
    last_id = res[-1]["id"] if res else 0
    meta["id_above_used"] = last_id
    call("obs_brazil_idasc_id_above", obs,
         {**bra, "per_page": 200, "order_by": "id", "order": "asc", "id_above": last_id})
    # id_above far into the id space still reports totals and has no 10k cap on page 1
    call("obs_brazil_idasc_id_above_300M", obs,
         {**bra, "per_page": 10, "order_by": "id", "order": "asc", "id_above": 300_000_000})

    # 6. order_by=updated_at
    call("obs_brazil_order_updated_at_desc", obs,
         {**bra, "per_page": 50, "order_by": "updated_at", "order": "desc"})
    call("obs_brazil_order_updated_at_asc", obs,
         {**bra, "per_page": 50, "order_by": "updated_at", "order": "asc"})

    # 7. updated_since now-24h
    call("obs_brazil_updated_since_24h_default", obs,
         {**bra, "per_page": 200, "updated_since": since_24h})
    call("obs_brazil_updated_since_24h_idasc", obs,
         {**bra, "per_page": 200, "updated_since": since_24h, "order_by": "id", "order": "asc"})
    call("obs_brazil_updated_since_24h_updasc", obs,
         {**bra, "per_page": 200, "updated_since": since_24h, "order_by": "updated_at",
          "order": "asc"})

    # 8. Window sizing (counts only)
    month_start = (now.replace(day=1) - timedelta(days=1)).replace(day=1)  # previous month
    month_end = now.replace(day=1) - timedelta(days=1)
    d1, d2 = month_start.date().isoformat(), month_end.date().isoformat()
    day = (now - timedelta(days=2)).date().isoformat()
    meta.update({"window_month_d1": d1, "window_month_d2": d2, "window_day": day})
    call("count_created_month", obs, {**bra, "per_page": 0, "created_d1": d1, "created_d2": d2})
    call("count_observed_month", obs, {**bra, "per_page": 0, "d1": d1, "d2": d2})
    call("count_created_day", obs, {**bra, "per_page": 0, "created_d1": day, "created_d2": day})
    call("count_verifiable_research", obs,
         {**bra, "per_page": 0, "quality_grade": "research", "verifiable": "true"})

    # 9. Geoprivacy samples
    call("obs_brazil_geoprivacy_obscured", obs, {**bra, "per_page": 30, "geoprivacy": "obscured"})
    call("obs_brazil_taxon_geoprivacy_obscured", obs,
         {**bra, "per_page": 30, "taxon_geoprivacy": "obscured"})

    # 10. Sounds sample
    call("obs_brazil_with_sounds", obs, {**bra, "per_page": 30, "sounds": "true"})

    # 11. Locale effect on nested taxon
    call("obs_brazil_locale_ptbr", obs,
         {**bra, "per_page": 30, "locale": "pt-BR", "preferred_place_id": BRAZIL_PLACE_ID})

    # Pick ids from the profiling pages
    all_obs = [o for pg in profile_pages for o in pg.get("results", [])]
    first = next((o for o in all_obs if o.get("taxon") and o.get("identifications_count", 0) > 1),
                 all_obs[0] if all_obs else None)
    if first:
        meta["single_observation_id"] = first["id"]
        call("observation_single", f"/observations/{first['id']}")
        tid = first["taxon"]["id"] if first.get("taxon") else None
        if tid:
            meta["single_taxon_id"] = tid
            call("taxon_single_ptbr", f"/taxa/{tid}",
                 {"locale": "pt-BR", "preferred_place_id": BRAZIL_PLACE_ID})
    taxon_ids = list(dict.fromkeys(o["taxon"]["id"] for o in all_obs if o.get("taxon")))[:30]
    meta["batch_taxon_ids"] = taxon_ids
    if taxon_ids:
        call("taxa_batch_ptbr", "/taxa/" + ",".join(map(str, taxon_ids)),
             {"locale": "pt-BR", "preferred_place_id": BRAZIL_PLACE_ID})

    # 12. Places referenced by observations (states / municipalities)
    pids = Counter(pid for o in all_obs for pid in (o.get("place_ids") or []))
    top_pids = [p for p, _ in pids.most_common(100)]
    meta["places_batch_ids"] = top_pids
    if top_pids:
        call("places_batch_from_obs", "/places/" + ",".join(map(str, top_pids)))

    # 13. Projects referenced
    proj_ids = list(dict.fromkeys(
        po.get("project", {}).get("id") or po.get("project_id")
        for o in all_obs for po in (o.get("project_observations") or [])))
    proj_ids = [p for p in proj_ids if p][:20]
    meta["projects_batch_ids"] = proj_ids
    if proj_ids:
        call("projects_batch", "/projects/" + ",".join(map(str, proj_ids)))

    # 14. Identifications and species counts
    call("identifications_brazil", "/identifications", {**bra, "per_page": 50})
    call("species_counts_brazil", "/observations/species_counts", {**bra, "per_page": 50})

    # 15. Deletions
    call("obs_deleted_since_24h", "/observations/deleted", {"since": since_24h})
    call("obs_deleted_since_7d", "/observations/deleted",
         {"since": (now - timedelta(days=7)).isoformat()})

    # 16. Official guidance. The www.inaturalist.org/pages/* HTML pages answered 403 with a
    # Cloudflare "Just a moment..." challenge to scripted clients on 2026-11-27, so the
    # terms / rate-limit text is taken from the API's own OpenAPI spec (info.description).
    call("swagger", "/swagger.json")

    (SAMPLES / "_headers.json").write_text(json.dumps(_headers_log, indent=2), encoding="utf-8")
    (SAMPLES / "_run_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(f"\n{len(_headers_log)} requests made.")


# --------------------------------------------------------------------------- analyze
def load(name: str) -> dict:
    p = SAMPLES / f"{name}.json"
    if not p.exists():
        return {}
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except ValueError:
        return {"_unparseable_body": p.read_text(encoding="utf-8", errors="replace")[:500]}


def tname(v) -> str:
    if v is None:
        return "null"
    return {bool: "bool", int: "int", float: "float", str: "str", list: "array",
            dict: "object"}.get(type(v), type(v).__name__)


def is_empty(v) -> bool:
    return v == "" or v == [] or v == {}


class Profiler:
    """Path-based profiler: for each path counts occurrences, nulls, empties, types, lengths."""

    def __init__(self, max_depth: int = 3):
        self.max_depth = max_depth
        self.stats: dict[str, dict] = defaultdict(lambda: {
            "present": 0, "null": 0, "empty": 0, "types": Counter(), "lengths": [],
            "examples": []})
        self.parents: Counter = Counter()

    def add(self, obj: dict, prefix: str = "", depth: int = 0) -> None:
        self.parents[prefix or "$"] += 1
        for k, v in obj.items():
            path = f"{prefix}.{k}" if prefix else k
            s = self.stats[path]
            s["present"] += 1
            s["types"][tname(v)] += 1
            if v is None:
                s["null"] += 1
            elif is_empty(v):
                s["empty"] += 1
            if isinstance(v, list):
                s["lengths"].append(len(v))
            if isinstance(v, (str, int, float, bool)) and len(s["examples"]) < 2 \
                    and v not in s["examples"]:
                s["examples"].append(v if not isinstance(v, str) else v[:120])
            if depth < self.max_depth:
                if isinstance(v, dict):
                    self.add(v, path, depth + 1)
                elif isinstance(v, list):
                    for it in v:
                        if isinstance(it, dict):
                            self.add(it, path + "[]", depth + 1)

    def report(self) -> dict:
        out = {}
        for path, s in sorted(self.stats.items()):
            parent = path.rsplit(".", 1)[0] if "." in path else "$"
            n_parent = self.parents.get(parent, 0)
            row = {
                "parent_rows": n_parent,
                "present": s["present"],
                "missing_key_pct": round(100 * (n_parent - s["present"]) / n_parent, 1)
                if n_parent else None,
                "null_pct": round(100 * s["null"] / n_parent, 1) if n_parent else None,
                "empty_pct": round(100 * s["empty"] / n_parent, 1) if n_parent else None,
                "types": dict(s["types"]),
            }
            if s["lengths"]:
                L = s["lengths"]
                row["array_len"] = {"min": min(L), "max": max(L),
                                    "mean": round(statistics.mean(L), 2),
                                    "median": statistics.median(L)}
            if s["examples"]:
                row["examples"] = s["examples"]
            out[path] = row
        return out


def dist(values) -> dict:
    return dict(Counter("null" if v is None else str(v) for v in values).most_common())


def parse_ts(s: str | None):
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None


def monotonic(vals, desc=False) -> bool:
    pairs = zip(vals, vals[1:])
    return all((a >= b) if desc else (a <= b) for a, b in pairs)


def analyze() -> None:
    meta = load("_run_meta")
    headers = json.loads((SAMPLES / "_headers.json").read_text(encoding="utf-8"))
    summary: dict = {"generated_at_utc": datetime.now(timezone.utc).isoformat(),
                     "run_meta": meta, "request_count": len(headers)}

    # ---- requests / headers
    interesting = ("x-ratelimit", "retry-after", "ratelimit", "cache-control", "etag",
                   "x-cache", "via", "server", "content-type", "age", "x-response-time",
                   "x-request-id", "access-control")
    hdr_names = Counter(h.lower() for e in headers for h in e["headers"])
    summary["requests"] = [{k: e[k] for k in ("name", "status_code", "elapsed_s", "bytes", "url")}
                           for e in headers]
    summary["response_header_names_seen"] = dict(hdr_names)
    summary["rate_limit_headers_found"] = sorted(
        h for h in hdr_names if "ratelimit" in h or "retry" in h)
    summary["header_examples"] = {
        h: sorted({e["headers"][k] for e in headers for k in e["headers"] if k.lower() == h})[:5]
        for h in hdr_names if any(h.startswith(p) for p in interesting)}
    summary["latency_s"] = {
        "min": min(e["elapsed_s"] for e in headers), "max": max(e["elapsed_s"] for e in headers),
        "median": statistics.median(e["elapsed_s"] for e in headers)}

    # ---- Brazil place
    pl = load("places_6878").get("results", [{}])[0]
    summary["brazil_place"] = {k: pl.get(k) for k in (
        "id", "name", "display_name", "place_type", "admin_level", "ancestor_place_ids",
        "bbox_area", "uuid", "slug")}

    # ---- totals, per_page, cap
    p1 = load("obs_brazil_page1_pp200")
    pp500 = load("obs_brazil_pp500")
    summary["observations_brazil"] = {
        "total_results": p1.get("total_results"),
        "per_page_200_returned": len(p1.get("results", [])),
        "per_page_500_requested_per_page_echo": pp500.get("per_page"),
        "per_page_500_returned": len(pp500.get("results", [])),
        "per_page_500_error": pp500.get("error") or pp500.get("_unparseable_body"),
    }
    cap = {}
    for n in ("obs_brazil_page51_pp200_cap", "obs_brazil_page50_pp200",
              "obs_brazil_page10000_pp1", "obs_brazil_page10001_pp1_cap"):
        d = load(n)
        st = next((e["status_code"] for e in headers if e["name"] == n), None)
        cap[n] = {"status_code": st, "results": len(d.get("results", []))
                  if isinstance(d.get("results"), list) else None,
                  "total_results": d.get("total_results"),
                  "error_body": None if "results" in d else d}
    summary["pagination_cap"] = cap

    # ---- id_above
    a = load("obs_brazil_idasc_p1").get("results", [])
    b_doc = load("obs_brazil_idasc_id_above")
    b = b_doc.get("results", [])
    far = load("obs_brazil_idasc_id_above_300M")
    ida, idb = [o["id"] for o in a], [o["id"] for o in b]
    summary["id_above_paging"] = {
        "page1_first_last_id": [ida[0], ida[-1]] if ida else None,
        "page1_total_results": load("obs_brazil_idasc_p1").get("total_results"),
        "id_above": meta.get("id_above_used"),
        "next_first_last_id": [idb[0], idb[-1]] if idb else None,
        "next_total_results": b_doc.get("total_results"),
        "all_next_ids_gt_id_above": all(i > meta.get("id_above_used", 0) for i in idb),
        "ascending": monotonic(ida) and monotonic(idb),
        "overlap": len(set(ida) & set(idb)),
        "id_above_300M_total_results": far.get("total_results"),
        "id_above_300M_first_ids": [o["id"] for o in far.get("results", [])][:5],
    }

    # ---- order_by=updated_at
    def upd_info(n):
        d = load(n)
        r = d.get("results", [])
        u = [parse_ts(o.get("updated_at")) for o in r]
        u = [x for x in u if x]
        return {"returned": len(r), "total_results": d.get("total_results"),
                "first_updated_at": r[0].get("updated_at") if r else None,
                "last_updated_at": r[-1].get("updated_at") if r else None,
                "sorted_desc": monotonic(u, desc=True), "sorted_asc": monotonic(u),
                "error": d.get("error")}
    summary["order_by_updated_at"] = {
        "desc": upd_info("obs_brazil_order_updated_at_desc"),
        "asc": upd_info("obs_brazil_order_updated_at_asc")}

    # ---- updated_since
    since = parse_ts(meta.get("updated_since_24h"))
    us = {}
    for n in ("obs_brazil_updated_since_24h_default", "obs_brazil_updated_since_24h_idasc",
              "obs_brazil_updated_since_24h_updasc"):
        d = load(n)
        r = d.get("results", [])
        u = [parse_ts(o.get("updated_at")) for o in r]
        c = [parse_ts(o.get("created_at")) for o in r]
        ids = [o["id"] for o in r]
        us[n] = {
            "total_results": d.get("total_results"), "returned": len(r),
            "all_updated_at_ge_since": all(x and x >= since for x in u) if since else None,
            "min_updated_at": min(u).isoformat() if u else None,
            "max_updated_at": max(u).isoformat() if u else None,
            "created_before_since": sum(1 for x in c if x and since and x < since),
            "created_before_since_pct": round(100 * sum(1 for x in c if x and x < since) / len(c), 1)
            if c else None,
            "oldest_created_at_in_page": min(c).isoformat() if c else None,
            "ids_ascending": monotonic(ids), "ids_descending": monotonic(ids, desc=True),
            "updated_at_ascending": monotonic(u), "updated_at_descending": monotonic(u, desc=True),
            "created_at_descending": monotonic(c, desc=True),
        }
    summary["updated_since_24h"] = us

    # ---- window sizing
    summary["window_counts"] = {n: load(n).get("total_results") for n in (
        "count_created_month", "count_observed_month", "count_created_day",
        "count_verifiable_research")}

    # ---- profile 600 observations
    pages = [load(f"obs_brazil_page{p}_pp200").get("results", []) for p in (1, 2, 3)]
    rows = [o for pg in pages for o in pg]
    prof = Profiler(max_depth=3)
    for o in rows:
        prof.add(o)
    rep = prof.report()
    summary["profile_n_observations"] = len(rows)
    summary["profile_top_level_fields"] = {k: v for k, v in rep.items() if "." not in k}
    summary["profile_nested_fields"] = {k: v for k, v in rep.items() if "." in k}

    ids = [o["id"] for o in rows]
    dup_ids = [i for i, c in Counter(ids).items() if c > 1]
    photo_owner = defaultdict(set)
    for o in rows:
        for ph in o.get("photos") or []:
            photo_owner[ph["id"]].add(o["id"])
    shared_photos = {k: sorted(v) for k, v in photo_owner.items() if len(v) > 1}
    idents = [i for o in rows for i in (o.get("identifications") or [])]
    photos = [p for o in rows for p in (o.get("photos") or [])]
    sounds = [s for o in rows for s in (o.get("sounds") or [])]
    summary["profile_checks"] = {
        "duplicate_observation_ids_across_pages": dup_ids,
        "distinct_photos": len(photo_owner),
        "photos_in_more_than_one_observation": shared_photos,
        "obs_photos_vs_observation_photos_mismatch": sum(
            1 for o in rows if len(o.get("photos") or []) != len(o.get("observation_photos") or [])),
        "distinct_users": len({o["user"]["id"] for o in rows if o.get("user")}),
        "distinct_taxa_obs": len({o["taxon"]["id"] for o in rows if o.get("taxon")}),
        "identifications_total": len(idents),
        "identifications_distinct_taxa": len({i["taxon"]["id"] for i in idents if i.get("taxon")}),
        "page_created_at_range": [rows[-1].get("created_at"), rows[0].get("created_at")]
        if rows else None,
    }
    summary["distributions"] = {
        "quality_grade": dist(o.get("quality_grade") for o in rows),
        "geoprivacy": dist(o.get("geoprivacy") for o in rows),
        "taxon_geoprivacy": dist(o.get("taxon_geoprivacy") for o in rows),
        "obscured": dist(o.get("obscured") for o in rows),
        "license_code_obs": dist(o.get("license_code") for o in rows),
        "license_code_photos": dist(p.get("license_code") for p in photos),
        "license_code_sounds": dist(s.get("license_code") for s in sounds),
        "taxon_rank": dist((o.get("taxon") or {}).get("rank") for o in rows),
        "taxon_iconic_taxon_name": dist((o.get("taxon") or {}).get("iconic_taxon_name") for o in rows),
        "taxon_is_active": dist((o.get("taxon") or {}).get("is_active") for o in rows),
        "identification_category": dist(i.get("category") for i in idents),
        "identification_current": dist(i.get("current") for i in idents),
        "identification_own_observation": dist(i.get("own_observation") for i in idents),
        "identification_disagreement": dist(i.get("disagreement") for i in idents),
        "captive": dist(o.get("captive") for o in rows),
        "spam": dist(o.get("spam") for o in rows),
        "mappable": dist(o.get("mappable") for o in rows),
        "time_zone": dist(o.get("time_zone") for o in rows),
        "observed_time_zone": dist(o.get("observed_time_zone") for o in rows),
        "created_time_zone": dist(o.get("created_time_zone") for o in rows),
        "annotation_controlled_attribute_id": dist(
            a.get("controlled_attribute_id") for o in rows for a in (o.get("annotations") or [])),
        "ofv_datatype": dist(f.get("datatype") for o in rows for f in (o.get("ofvs") or [])),
        "quality_metric_metric": dist(
            q.get("metric") for o in rows for q in (o.get("quality_metrics") or [])),
        "places_per_obs_len": dist(len(o.get("place_ids") or []) for o in rows),
    }

    # timestamps
    def first_val(key):
        return [o.get(key) for o in rows if o.get(key) is not None][:3]
    summary["timestamp_examples"] = {k: first_val(k) for k in (
        "created_at", "updated_at", "time_observed_at", "observed_on", "observed_on_string",
        "created_at_details", "observed_on_details", "time_zone_offset")}
    summary["timestamp_examples"]["identification_created_at"] = [
        i.get("created_at") for i in idents[:3]]
    summary["timestamp_examples"]["photo_keys"] = sorted(photos[0].keys()) if photos else None

    # photo url sizes / dimensions
    summary["photo_examples"] = [{k: p.get(k) for k in (
        "id", "url", "license_code", "attribution", "original_dimensions", "flags")}
        for p in photos[:3]]
    summary["photo_url_size_tokens"] = dist(
        (p.get("url") or "").rsplit("/", 1)[-1].split(".")[0] for p in photos)

    # geoprivacy
    geo = []
    for n in ("obs_brazil_geoprivacy_obscured", "obs_brazil_taxon_geoprivacy_obscured"):
        for o in load(n).get("results", [])[:4]:
            geo.append({"source": n, **{k: o.get(k) for k in (
                "id", "geoprivacy", "taxon_geoprivacy", "obscured", "location", "geojson",
                "positional_accuracy", "public_positional_accuracy", "place_guess", "mappable")},
                "has_private_location_key": "private_location" in o,
                "taxon_name": (o.get("taxon") or {}).get("name")})
    summary["geoprivacy_examples"] = geo
    summary["geoprivacy_totals"] = {
        n: load(n).get("total_results") for n in (
            "obs_brazil_geoprivacy_obscured", "obs_brazil_taxon_geoprivacy_obscured",
            "obs_brazil_with_sounds")}
    obscured_rows = [o for o in rows if o.get("obscured")]
    summary["obscured_in_profile"] = {
        "count": len(obscured_rows),
        "public_positional_accuracy_values": dist(
            o.get("public_positional_accuracy") for o in obscured_rows),
        "positional_accuracy_null_pct_overall": round(
            100 * sum(o.get("positional_accuracy") is None for o in rows) / len(rows), 1)
        if rows else None,
    }

    # sounds
    snd = [s for o in load("obs_brazil_with_sounds").get("results", []) for s in o.get("sounds") or []]
    summary["sound_examples"] = snd[:2]
    summary["sound_license_distribution"] = dist(s.get("license_code") for s in snd)

    # locale
    loc = load("obs_brazil_locale_ptbr").get("results", [])
    summary["locale_ptbr_common_names"] = [
        {"taxon": (o.get("taxon") or {}).get("name"),
         "preferred_common_name": (o.get("taxon") or {}).get("preferred_common_name")}
        for o in loc[:8]]

    # single observation vs list
    single = load("observation_single").get("results", [{}])[0]
    listed = next((o for o in rows if o["id"] == single.get("id")), {})
    summary["single_observation_vs_list"] = {
        "id": single.get("id"),
        "keys_only_in_single": sorted(set(single) - set(listed)),
        "keys_only_in_list": sorted(set(listed) - set(single)),
        "taxon_keys_only_in_single": sorted(set(single.get("taxon") or {}) -
                                            set(listed.get("taxon") or {})),
    }

    # taxa
    tx = load("taxon_single_ptbr").get("results", [{}])[0]
    obs_taxon = next((o["taxon"] for o in rows if o.get("taxon") and o["taxon"]["id"] == tx.get("id")),
                     {})
    summary["taxon_endpoint"] = {
        "id": tx.get("id"), "name": tx.get("name"), "rank": tx.get("rank"),
        "preferred_common_name": tx.get("preferred_common_name"),
        "keys_only_in_taxa_endpoint": sorted(set(tx) - set(obs_taxon)),
        "keys_only_in_nested_obs_taxon": sorted(set(obs_taxon) - set(tx)),
        "ancestors_len": len(tx.get("ancestors") or []),
        "conservation_statuses_len": len(tx.get("conservation_statuses") or []),
        "conservation_statuses_sample": (tx.get("conservation_statuses") or [])[:2],
        "establishment_means": tx.get("establishment_means"),
        "listed_taxa_len": len(tx.get("listed_taxa") or []),
        "names_locales": sorted({n.get("locale") for n in tx.get("names") or []}) if tx.get("names") else None,
    }
    tb = load("taxa_batch_ptbr")
    tbr = tb.get("results", [])
    summary["taxa_batch"] = {
        "requested": len(meta.get("batch_taxon_ids", [])), "returned": len(tbr),
        "total_results": tb.get("total_results"),
        "keys": sorted(set().union(*[set(t) for t in tbr])) if tbr else None,
        "with_conservation_status": sum(1 for t in tbr if t.get("conservation_status")),
        "with_conservation_statuses": sum(1 for t in tbr if t.get("conservation_statuses")),
        "with_establishment_means": sum(1 for t in tbr if t.get("establishment_means")),
        "with_ancestors": sum(1 for t in tbr if t.get("ancestors")),
        "with_preferred_common_name": sum(1 for t in tbr if t.get("preferred_common_name")),
        "establishment_means_sample": [t.get("establishment_means") for t in tbr
                                       if t.get("establishment_means")][:2],
    }
    nested_tax = [o["taxon"] for o in rows if o.get("taxon")]
    summary["nested_taxon_coverage"] = {
        "n": len(nested_tax),
        "with_ancestor_ids": sum(1 for t in nested_tax if t.get("ancestor_ids")),
        "with_conservation_status": sum(1 for t in nested_tax if t.get("conservation_status")),
        "with_establishment_means": sum(1 for t in nested_tax if t.get("establishment_means")),
        "with_preferred_common_name": sum(1 for t in nested_tax if t.get("preferred_common_name")),
        "keys": sorted(set().union(*[set(t) for t in nested_tax])) if nested_tax else None,
    }

    # places batch
    pb = load("places_batch_from_obs").get("results", [])
    summary["places_batch"] = {
        "requested": len(meta.get("places_batch_ids", [])), "returned": len(pb),
        "place_type_admin_level": dist(f"{p.get('place_type')}|{p.get('admin_level')}" for p in pb),
        "examples": [{k: p.get(k) for k in ("id", "name", "display_name", "place_type",
                                            "admin_level", "ancestor_place_ids")}
                     for p in pb if p.get("admin_level") in (10, 20)][:6],
    }

    # projects
    pj = load("projects_batch").get("results", [])
    summary["projects_batch"] = {"requested": len(meta.get("projects_batch_ids", [])),
                                 "returned": len(pj),
                                 "project_type": dist(p.get("project_type") for p in pj),
                                 "keys": sorted(set().union(*[set(p) for p in pj])) if pj else None}

    # identifications / species counts
    ide = load("identifications_brazil")
    summary["identifications_endpoint"] = {
        "total_results": ide.get("total_results"),
        "keys": sorted(ide["results"][0].keys()) if ide.get("results") else None,
        "has_observation_embedded": bool(ide.get("results") and ide["results"][0].get("observation")),
    }
    sc = load("species_counts_brazil")
    summary["species_counts_endpoint"] = {
        "total_results": sc.get("total_results"),
        "first": [{"count": r.get("count"), "taxon": r["taxon"].get("name"),
                   "common": r["taxon"].get("preferred_common_name")}
                  for r in (sc.get("results") or [])[:5]],
    }

    # deletions
    for n in ("obs_deleted_since_24h", "obs_deleted_since_7d"):
        d = load(n)
        st = next((e["status_code"] for e in headers if e["name"] == n), None)
        summary[n] = {"status_code": st, "total_results": d.get("total_results"),
                      "returned": len(d.get("results", [])) if isinstance(d.get("results"), list) else None,
                      "per_page": d.get("per_page"),
                      "sample": (d.get("results") or [])[:5] if isinstance(d.get("results"), list) else d}

    (SAMPLES / "_summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False,
                                                      default=str), encoding="utf-8")
    print(f"_summary.json written ({len(rows)} observations profiled).")


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "all"
    if mode in ("all", "fetch"):
        fetch()
    if mode in ("all", "analyze"):
        analyze()
