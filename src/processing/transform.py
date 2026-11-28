"""Bronze DataFrames -> one DataFrame per Silver table.

Rules
- Each child table is built from the SAME deduplicated observation DataFrame with ONE explode
  (never two explodes in one select, so arrays are never cross-multiplied).
- Observations: latest version per id (source_updated_at desc, then fetched_at, then file).
  Children inherit the parent's source_updated_at and source_file_path.
- Shared entities (users, taxa, photos, sounds, places): latest version per key across all
  occurrences in the batch.
- All timestamps are parsed from ISO-8601 with offset and kept as UTC instants
  (spark.sql.session.timeZone=UTC). Empty strings become NULL.
- record_hash = sha256 of the JSON of the business columns (stable column order).
"""
from __future__ import annotations

from dataclasses import dataclass, field

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from loading.table_specs import SPECS

TECH = ["source_updated_at", "source_file_path"]


# ------------------------------------------------------------------ helpers
def nz(c) -> Column:
    """'' -> NULL for strings."""
    c = F.col(c) if isinstance(c, str) else c
    return F.when(F.trim(c) == "", F.lit(None)).otherwise(c)


def ts(c) -> Column:
    c = F.col(c) if isinstance(c, str) else c
    return F.try_to_timestamp(nz(c))


def dedup_latest(df: DataFrame, keys: list[str]) -> DataFrame:
    order = [F.col("source_updated_at").desc_nulls_last()]
    if "_fetched_at" in df.columns:
        order.append(F.col("_fetched_at").desc_nulls_last())
    order.append(F.col("source_file_path").desc())
    w = Window.partitionBy(*keys).orderBy(*order)
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def with_hash(df: DataFrame, table: str, hash_cols: list[str] | None = None,
              out: str = "record_hash") -> DataFrame:
    cols = hash_cols or SPECS[table].hash_columns
    return df.withColumn(out, F.sha2(F.to_json(F.struct(*[F.col(c) for c in cols])), 256))


def finalize(df: DataFrame, table: str) -> DataFrame:
    """Hash + select exactly the staging columns (minus etl_* added at write time)."""
    spec = SPECS[table]
    df = with_hash(df, table)
    if spec.enrichment_columns:
        df = with_hash(df, table, spec.enrichment_columns, "enrichment_hash") \
            .withColumn("enrichment_hash",
                        F.when(F.col("is_enriched"), F.col("enrichment_hash")))
    return df.select(*spec.staged_columns)


@dataclass
class Rejects:
    frames: list[DataFrame] = field(default_factory=list)

    def add(self, df: DataFrame, entity: str, severity: str, reason: str,
            id_col: str = "id") -> None:
        self.frames.append(df.select(
            F.lit(entity).alias("entity"), F.col("_source_file_path").alias("file_path"),
            F.col(id_col).cast("string").alias("record_id"), F.lit(severity).alias("severity"),
            F.lit(reason).alias("reason"),
            F.substring(F.coalesce(F.col("_corrupt_record"), F.lit("")), 1, 500)
            .alias("raw_excerpt")))

    def union(self, spark) -> DataFrame | None:
        if not self.frames:
            return None
        out = self.frames[0]
        for f in self.frames[1:]:
            out = out.unionByName(f)
        return out


# ------------------------------------------------------------------ observations
def clean_observations(raw: DataFrame, rejects: Rejects) -> DataFrame:
    df = raw.withColumn("source_updated_at", ts("updated_at")) \
        .withColumn("_created_at", ts("created_at")) \
        .withColumn("source_file_path", F.col("_source_file_path"))
    bad = F.col("_corrupt_record").isNotNull() | F.col("id").isNull() | \
        F.col("user.id").isNull() | F.col("_created_at").isNull() | \
        F.col("source_updated_at").isNull()
    rejects.add(df.filter(bad), "observations", "reject",
                "corrupt record or missing id/user.id/created_at/updated_at")
    df = df.filter(~bad)

    # coordinates: geojson [lon, lat], fallback "lat,lon"
    loc = F.split(F.col("location"), ",")
    lat = F.coalesce(F.col("geojson.coordinates")[1], loc[0].cast("double"))
    lon = F.coalesce(F.col("geojson.coordinates")[0], loc[1].cast("double"))
    df = df.withColumn("_lat", lat).withColumn("_lon", lon)
    bad_coord = (F.col("_lat").isNotNull() & ~F.col("_lat").between(-90, 90)) | \
        (F.col("_lon").isNotNull() & ~F.col("_lon").between(-180, 180)) | \
        (F.col("_lat").isNull() != F.col("_lon").isNull())
    rejects.add(df.filter(bad_coord), "observations", "warning",
                "invalid coordinates set to NULL")
    df = df.withColumn("_lat", F.when(bad_coord, None).otherwise(F.col("_lat"))) \
           .withColumn("_lon", F.when(bad_coord, None).otherwise(F.col("_lon")))
    bad_qg = F.col("quality_grade").isNotNull() & \
        ~F.col("quality_grade").isin("research", "needs_id", "casual")
    rejects.add(df.filter(bad_qg), "observations", "reject", "unknown quality_grade")
    return df.filter(~bad_qg)


def observations_table(obs: DataFrame) -> DataFrame:
    df = obs.select(
        F.col("id").alias("observation_id"), nz("uuid").alias("observation_uuid"),
        F.col("user.id").alias("user_id"), F.col("taxon.id").alias("taxon_id"),
        F.col("community_taxon_id"), F.col("quality_grade"), nz("species_guess").alias("species_guess"),
        nz("description").alias("description"), F.try_to_date(nz("observed_on")).alias("observed_on"),
        ts("time_observed_at").alias("observed_at"), nz("observed_on_string").alias("observed_on_string"),
        nz("observed_time_zone").alias("observed_time_zone"), F.col("_created_at").alias("created_at"),
        F.col("_lat").alias("latitude"), F.col("_lon").alias("longitude"),
        F.col("positional_accuracy").cast("int").alias("positional_accuracy_m"),
        F.col("public_positional_accuracy").cast("int").alias("public_positional_accuracy_m"),
        nz("geoprivacy").alias("geoprivacy"), nz("taxon_geoprivacy").alias("taxon_geoprivacy"),
        F.col("obscured").alias("is_obscured"), nz("place_guess").alias("place_guess"),
        nz("license_code").alias("license_code"), F.col("captive").alias("is_captive"),
        F.col("mappable").alias("is_mappable"), F.col("spam").alias("is_spam"),
        *[F.col(c).cast("int").alias(c) for c in (
            "identifications_count", "num_identification_agreements",
            "num_identification_disagreements", "comments_count", "faves_count",
            "cached_votes_total")],
        F.col("owners_identification_from_vision"),
        F.col("oauth_application_id").cast("int").alias("oauth_application_id"),
        F.col("site_id").cast("int").alias("site_id"), nz("uri").alias("uri"),
        *TECH)
    return finalize(df, "observations")


def _user_cols(prefix: str) -> list[Column]:
    p = prefix
    return [F.col(f"{p}.id").alias("user_id"), nz(f"{p}.login").alias("login"),
            nz(f"{p}.name").alias("name"), nz(f"{p}.orcid").alias("orcid"),
            ts(f"{p}.created_at").alias("user_created_at"),
            F.col(f"{p}.observations_count").cast("int").alias("observations_count"),
            F.col(f"{p}.identifications_count").cast("int").alias("identifications_count"),
            F.col(f"{p}.species_count").cast("int").alias("species_count"),
            F.col(f"{p}.suspended").alias("is_suspended"), F.col(f"{p}.spam").alias("is_spam"),
            F.col(f"{p}.site_id").cast("int").alias("site_id")]


def _child(obs: DataFrame, array_col: str, alias: str = "c") -> DataFrame:
    """One explode per child table, from the deduplicated observation rows."""
    return obs.select(F.col("id").alias("observation_id"), *TECH, "_fetched_at",
                      F.explode(array_col).alias(alias))


def users_table(obs: DataFrame) -> DataFrame:
    parts = [obs.select(*_user_cols("user"), *TECH, "_fetched_at")]
    for arr in ("identifications", "comments", "annotations", "ofvs"):
        ch = _child(obs, arr)
        parts.append(ch.filter(F.col("c.user.id").isNotNull())
                     .select(*_user_cols("c.user"), *TECH, "_fetched_at"))
    df = parts[0]
    for p in parts[1:]:
        df = df.unionByName(p)
    df = dedup_latest(df.filter(F.col("user_id").isNotNull()), ["user_id"]) \
        .withColumn("is_stub", F.lit(False))
    return finalize(df, "users")


def _taxon_core(prefix: str) -> list[Column]:
    p = prefix
    return [F.col(f"{p}.id").alias("taxon_id"), nz(f"{p}.name").alias("name"),
            nz(f"{p}.rank").alias("rank"), F.col(f"{p}.rank_level").alias("rank_level"),
            F.col(f"{p}.parent_id").alias("parent_id"), nz(f"{p}.ancestry").alias("ancestry"),
            F.col(f"{p}.iconic_taxon_id").alias("iconic_taxon_id"),
            nz(f"{p}.iconic_taxon_name").alias("iconic_taxon_name"),
            nz(f"{p}.preferred_common_name").alias("preferred_common_name_pt_br"),
            F.col(f"{p}.is_active").alias("is_active"), F.col(f"{p}.extinct").alias("is_extinct"),
            F.col(f"{p}.observations_count").cast("int").alias("observations_count"),
            nz(f"{p}.wikipedia_url").alias("wikipedia_url"),
            F.col(f"{p}.ancestor_ids").alias("_ancestor_ids")]


def nested_taxa(obs: DataFrame) -> DataFrame:
    a = obs.filter(F.col("taxon.id").isNotNull()).select(*_taxon_core("taxon"), *TECH, "_fetched_at")
    ids = _child(obs, "identifications").filter(F.col("c.taxon.id").isNotNull()) \
        .select(*_taxon_core("c.taxon"), *TECH, "_fetched_at")
    return a.unionByName(ids)


def photos_tables(obs: DataFrame) -> tuple[DataFrame, DataFrame]:
    ph = _child(obs, "photos").filter(F.col("c.id").isNotNull())
    url = F.col("c.url")
    photos = ph.select(
        F.col("c.id").alias("photo_id"), nz("c.license_code").alias("license_code"),
        nz("c.attribution").alias("attribution"), url.alias("url_square"),
        F.regexp_replace(url, r"/square\.", "/{size}.").alias("url_template"),
        F.regexp_extract(url, r"^https?://([^/]+)/", 1).alias("host"),
        F.col("c.original_dimensions.width").cast("int").alias("original_width"),
        F.col("c.original_dimensions.height").cast("int").alias("original_height"),
        F.col("c.hidden").alias("is_hidden"), *TECH, "_fetched_at")
    photos = finalize(dedup_latest(photos, ["photo_id"]), "photos")
    op = _child(obs, "observation_photos").filter(F.col("c.id").isNotNull()).select(
        F.col("c.id").alias("observation_photo_id"), nz("c.uuid").alias("observation_photo_uuid"),
        "observation_id", F.col("c.photo_id").alias("photo_id"),
        F.col("c.position").cast("int").alias("position"), *TECH, "_fetched_at")
    return photos, finalize(dedup_latest(op, ["observation_photo_id"]), "observation_photos")


def sounds_tables(obs: DataFrame) -> tuple[DataFrame, DataFrame]:
    sd = _child(obs, "sounds").filter(F.col("c.id").isNotNull())
    sounds = sd.select(
        F.col("c.id").alias("sound_id"), nz("c.license_code").alias("license_code"),
        nz("c.attribution").alias("attribution"), nz("c.file_url").alias("file_url"),
        nz("c.file_content_type").alias("file_content_type"), nz("c.subtype").alias("subtype"),
        nz("c.native_sound_id").alias("native_sound_id"), F.col("c.hidden").alias("is_hidden"),
        *TECH, "_fetched_at")
    # link rows come from `sounds` (always present); observation_sounds only adds its own id
    links = sd.select("observation_id", F.col("c.id").alias("sound_id"), *TECH, "_fetched_at")
    os_ids = _child(obs, "observation_sounds").select(
        "observation_id", F.col("c.sound.id").alias("sound_id"),
        F.col("c.id").alias("observation_sound_id")).dropDuplicates(["observation_id", "sound_id"])
    links = links.join(os_ids, ["observation_id", "sound_id"], "left")
    return (finalize(dedup_latest(sounds, ["sound_id"]), "sounds"),
            finalize(dedup_latest(links, ["observation_id", "sound_id"]), "observation_sounds"))


def identifications_table(obs: DataFrame, rejects: Rejects) -> DataFrame:
    ch = _child(obs, "identifications")
    bad = F.col("c.id").isNull() | F.coalesce(F.col("c.taxon.id"), F.col("c.taxon_id")).isNull() \
        | F.col("c.user.id").isNull() | ts("c.created_at").isNull()
    rejects.add(ch.filter(bad).withColumn("_source_file_path", F.col("source_file_path"))
                .withColumn("_corrupt_record", F.lit(None).cast("string"))
                .withColumn("id", F.col("c.id")),
                "identifications", "reject", "missing id/taxon/user/created_at")
    df = ch.filter(~bad).select(
        F.col("c.id").alias("identification_id"), nz("c.uuid").alias("identification_uuid"),
        "observation_id", F.col("c.user.id").alias("user_id"),
        F.coalesce(F.col("c.taxon.id"), F.col("c.taxon_id")).alias("taxon_id"),
        F.col("c.previous_observation_taxon_id").alias("previous_observation_taxon_id"),
        nz("c.category").alias("category"), F.col("c.current").alias("is_current"),
        F.col("c.own_observation").alias("is_own_observation"),
        F.col("c.disagreement").alias("is_disagreement"), F.col("c.vision").alias("is_vision"),
        F.col("c.hidden").alias("is_hidden"), nz("c.body").alias("body"),
        ts("c.created_at").alias("created_at"), *TECH, "_fetched_at")
    return finalize(dedup_latest(df, ["identification_id"]), "identifications")


def observation_places_table(obs: DataFrame) -> DataFrame:
    df = obs.select(F.col("id").alias("observation_id"), *TECH, "_fetched_at",
                    F.explode_outer("place_ids").alias("place_id")) \
        .filter(F.col("place_id").isNotNull())
    return finalize(dedup_latest(df, ["observation_id", "place_id"]), "observation_places")


def annotations_table(obs: DataFrame) -> DataFrame:
    df = _child(obs, "annotations").filter(nz("c.uuid").isNotNull() &
                                           F.col("c.controlled_attribute_id").isNotNull() &
                                           F.col("c.controlled_value_id").isNotNull()).select(
        F.col("c.uuid").alias("annotation_uuid"), "observation_id",
        F.coalesce(F.col("c.user.id"), F.col("c.user_id")).alias("user_id"),
        F.col("c.controlled_attribute_id").cast("int").alias("controlled_attribute_id"),
        F.col("c.controlled_value_id").cast("int").alias("controlled_value_id"),
        F.col("c.vote_score").cast("int").alias("vote_score"), *TECH, "_fetched_at")
    return finalize(dedup_latest(df, ["annotation_uuid"]), "annotations")


def comments_table(obs: DataFrame) -> DataFrame:
    df = _child(obs, "comments").filter(F.col("c.id").isNotNull()).select(
        F.col("c.id").alias("comment_id"), nz("c.uuid").alias("comment_uuid"), "observation_id",
        F.col("c.user.id").alias("user_id"), nz("c.body").alias("body"),
        ts("c.created_at").alias("created_at"), F.col("c.hidden").alias("is_hidden"),
        *TECH, "_fetched_at")
    return finalize(dedup_latest(df, ["comment_id"]), "comments")


def observation_projects_table(obs: DataFrame) -> DataFrame:
    df = _child(obs, "project_observations").filter(
        F.col("c.id").isNotNull() & F.col("c.project.id").isNotNull()).select(
        F.col("c.id").alias("project_observation_id"),
        nz("c.uuid").alias("project_observation_uuid"), "observation_id",
        F.col("c.project.id").alias("project_id"), F.col("c.user_id").alias("added_by_user_id"),
        *TECH, "_fetched_at")
    return finalize(dedup_latest(df, ["project_observation_id"]), "observation_projects")


def ofv_table(obs: DataFrame) -> DataFrame:
    df = _child(obs, "ofvs").filter(F.col("c.id").isNotNull() & F.col("c.field_id").isNotNull()) \
        .select(F.col("c.id").alias("ofv_id"), nz("c.uuid").alias("ofv_uuid"), "observation_id",
                F.col("c.field_id").cast("int").alias("field_id"),
                nz("c.name").alias("field_name"), nz("c.value").alias("value"),
                nz("c.datatype").alias("datatype"),
                F.coalesce(F.col("c.user.id"), F.col("c.user_id")).alias("user_id"),
                *TECH, "_fetched_at")
    return finalize(dedup_latest(df, ["ofv_id"]), "observation_field_values")


# ------------------------------------------------------------------ taxa / places files
def clean_reference(raw: DataFrame, entity: str, rejects: Rejects) -> DataFrame:
    df = raw.withColumn("source_updated_at", ts("_fetched_at")) \
        .withColumn("source_file_path", F.col("_source_file_path"))
    bad = F.col("_corrupt_record").isNotNull() | F.col("id").isNull()
    rejects.add(df.filter(bad), entity, "reject", "corrupt record or missing id")
    return df.filter(~bad)


def enriched_taxa(tx: DataFrame) -> DataFrame:
    iucn = F.filter("conservation_statuses",
                    lambda s: (s["authority"] == "IUCN Red List") & s["place"].isNull())
    return tx.select(
        F.col("id").alias("taxon_id"), nz("name").alias("name"), nz("rank").alias("rank"),
        F.col("rank_level"), F.col("parent_id"), nz("ancestry").alias("ancestry"),
        F.col("iconic_taxon_id"), nz("iconic_taxon_name").alias("iconic_taxon_name"),
        nz("preferred_common_name").alias("preferred_common_name_pt_br"),
        F.col("is_active"), F.col("extinct").alias("is_extinct"),
        F.col("observations_count").cast("int").alias("observations_count"),
        nz("wikipedia_url").alias("wikipedia_url"), F.col("ancestor_ids").alias("_ancestor_ids"),
        nz("english_common_name").alias("english_common_name"),
        F.when(F.col("establishment_means.place.id") == 6878,
               nz("establishment_means.establishment_means")).alias("establishment_means_brazil"),
        nz(iucn[0]["status"]).alias("iucn_status"),
        F.lit(True).alias("is_enriched"), F.col("source_updated_at").alias("enriched_at"),
        *TECH, "_fetched_at")


def ancestor_taxa(tx: DataFrame) -> DataFrame:
    a = tx.select(*TECH, "_fetched_at", F.explode("ancestors").alias("a"))
    return a.select(*_taxon_core("a"), *TECH, "_fetched_at")


def conservation_statuses_table(tx: DataFrame) -> DataFrame:
    df = tx.select(F.col("id").alias("_tid"), *TECH, "_fetched_at",
                   F.explode("conservation_statuses").alias("c")).filter(F.col("c.id").isNotNull())
    df = df.select(
        F.col("c.id").alias("conservation_status_id"),
        F.coalesce(F.col("c.taxon_id"), F.col("_tid")).alias("taxon_id"),
        F.col("c.place.id").alias("place_id"), nz("c.status").alias("status"),
        F.col("c.iucn").cast("int").alias("iucn"), nz("c.authority").alias("authority"),
        nz("c.geoprivacy").alias("geoprivacy"), nz("c.url").alias("url"),
        ts("c.created_at").alias("source_created_at"), *TECH, "_fetched_at")
    return finalize(dedup_latest(df, ["conservation_status_id"]), "taxon_conservation_statuses")


def taxa_tables(nested: DataFrame, tx: DataFrame | None) -> tuple[DataFrame, DataFrame]:
    """Merge nested taxa, /taxa ancestors and enriched /taxa records.
    Core columns: latest version of any source. Enrichment columns: latest enriched record."""
    core_cols = ["taxon_id", "name", "rank", "rank_level", "parent_id", "ancestry",
                 "iconic_taxon_id", "iconic_taxon_name", "preferred_common_name_pt_br",
                 "is_active", "is_extinct", "observations_count", "wikipedia_url",
                 "_ancestor_ids", *TECH, "_fetched_at"]
    parts = [nested.select(*core_cols)]
    enr = None
    if tx is not None:
        e = enriched_taxa(tx)
        parts += [e.select(*core_cols), ancestor_taxa(tx).select(*core_cols)]
        enr = dedup_latest(e, ["taxon_id"]).select(
            "taxon_id", "english_common_name", "establishment_means_brazil", "iucn_status",
            "is_enriched", "enriched_at")
    allt = parts[0]
    for p in parts[1:]:
        allt = allt.unionByName(p)
    allt = allt.filter(F.col("taxon_id").isNotNull())
    core = dedup_latest(allt, ["taxon_id"])
    if enr is not None:
        core = core.join(enr, "taxon_id", "left")
    else:
        core = core.withColumn("english_common_name", F.lit(None).cast("string")) \
            .withColumn("establishment_means_brazil", F.lit(None).cast("string")) \
            .withColumn("iucn_status", F.lit(None).cast("string")) \
            .withColumn("is_enriched", F.lit(None).cast("boolean")) \
            .withColumn("enriched_at", F.lit(None).cast("timestamp"))
    core = core.withColumn("is_enriched", F.coalesce("is_enriched", F.lit(False))) \
        .withColumn("is_stub", F.lit(False))
    # closure rows from ancestor_ids (root first, the taxon itself last). Real data is not
    # consistent: full /taxa/{id} records omit the taxon itself from ancestor_ids, the same
    # taxon nested elsewhere includes it. Normalise, or rows flip-flop between versions.
    ids = F.col("_ancestor_ids")
    closure = F.when(ids.isNull() | (F.size(ids) == 0), ids) \
        .when(F.element_at(ids, -1) == F.col("taxon_id"), ids) \
        .otherwise(F.concat(ids, F.array(F.col("taxon_id"))))
    anc = core.select("taxon_id", *TECH, "_fetched_at",
                      F.posexplode(closure).alias("depth", "ancestor_taxon_id")) \
        .withColumn("depth", F.col("depth").cast("int"))
    return finalize(core, "taxa"), finalize(anc, "taxon_ancestors")


def places_table(pl: DataFrame) -> DataFrame:
    pts = F.flatten(F.col("bounding_box_geojson.coordinates"))     # array<array<double>>
    lons = F.transform(pts, lambda p: p[0])
    lats = F.transform(pts, lambda p: p[1])
    anc = F.col("ancestor_place_ids")
    df = pl.select(
        F.col("id").alias("place_id"), nz("uuid").alias("place_uuid"), nz("name").alias("name"),
        nz("display_name").alias("display_name"), nz("slug").alias("slug"),
        F.col("place_type").cast("int").alias("place_type"),
        F.col("admin_level").cast("int").alias("admin_level"),
        anc.alias("ancestor_place_ids"),
        F.when(F.size(anc) >= 2, F.element_at(anc, -2)).alias("parent_place_id"),
        F.array_min(lats).alias("bbox_min_lat"), F.array_min(lons).alias("bbox_min_lon"),
        F.array_max(lats).alias("bbox_max_lat"), F.array_max(lons).alias("bbox_max_lon"),
        F.col("bbox_area"),
        (F.col("admin_level").isin(0, 10, 20) & F.array_contains(anc, 6878)).alias("is_brazil_admin"),
        F.lit(False).alias("is_stub"), *TECH, "_fetched_at")
    return finalize(dedup_latest(df, ["place_id"]), "places")


# ------------------------------------------------------------------ assemble
def build_silver_frames(obs_raw: DataFrame | None, taxa_raw: DataFrame | None,
                        places_raw: DataFrame | None) -> tuple[dict[str, DataFrame], DataFrame | None]:
    rejects = Rejects()
    out: dict[str, DataFrame] = {}
    nested = None
    if obs_raw is not None:
        obs = clean_observations(obs_raw, rejects)
        # every child table explodes from this one deduplicated frame: compute it once
        obs = dedup_latest(obs, ["id"]).persist(StorageLevel.MEMORY_AND_DISK)
        out["observations"] = observations_table(obs)
        out["users"] = users_table(obs)
        out["photos"], out["observation_photos"] = photos_tables(obs)
        out["sounds"], out["observation_sounds"] = sounds_tables(obs)
        out["identifications"] = identifications_table(obs, rejects)
        out["observation_places"] = observation_places_table(obs)
        out["annotations"] = annotations_table(obs)
        out["comments"] = comments_table(obs)
        out["observation_projects"] = observation_projects_table(obs)
        out["observation_field_values"] = ofv_table(obs)
        nested = nested_taxa(obs)
    tx = clean_reference(taxa_raw, "taxa", rejects) if taxa_raw is not None else None
    if tx is not None:
        out["taxon_conservation_statuses"] = conservation_statuses_table(tx)
    if nested is not None or tx is not None:
        if nested is None:
            nested = ancestor_taxa(tx).limit(0)
        out["taxa"], out["taxon_ancestors"] = taxa_tables(nested, tx)
    if places_raw is not None:
        out["places"] = places_table(clean_reference(places_raw, "places", rejects))
    return out, rejects.union(None)
