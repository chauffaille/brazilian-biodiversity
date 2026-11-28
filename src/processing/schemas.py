"""Explicit Spark schemas for the Bronze pages (one record = one element of `results`).

Only the fields Silver needs are declared. Every other field iNaturalist is known to send is
listed in KNOWN_IGNORED, so schema-drift detection only reports fields that are really new
(`unexpected`) or declared fields that never appear (`missing`).
"""
from __future__ import annotations

from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, LongType, StringType,
                               StructField, StructType)


def _s(*fields: StructField) -> StructType:
    return StructType(list(fields))


def f(name, dtype):
    return StructField(name, dtype, True)


S, L, B, D = StringType(), LongType(), BooleanType(), DoubleType()

USER = _s(f("id", L), f("login", S), f("name", S), f("orcid", S), f("created_at", S),
          f("observations_count", L), f("identifications_count", L), f("species_count", L),
          f("suspended", B), f("spam", B), f("site_id", L))

TAXON_CORE_FIELDS = [f("id", L), f("name", S), f("rank", S), f("rank_level", D),
                     f("parent_id", L), f("ancestry", S), f("ancestor_ids", ArrayType(L)),
                     f("iconic_taxon_id", L), f("iconic_taxon_name", S),
                     f("preferred_common_name", S), f("is_active", B), f("extinct", B),
                     f("observations_count", L), f("wikipedia_url", S)]
TAXON_NESTED = _s(*TAXON_CORE_FIELDS)

PLACE_REF = _s(f("id", L), f("name", S), f("display_name", S), f("admin_level", L),
               f("ancestor_place_ids", ArrayType(L)))

OBSERVATION = _s(
    f("id", L), f("uuid", S), f("user", USER), f("taxon", TAXON_NESTED),
    f("community_taxon_id", L), f("quality_grade", S), f("species_guess", S),
    f("description", S), f("observed_on", S), f("time_observed_at", S),
    f("observed_on_string", S), f("observed_time_zone", S), f("created_at", S),
    f("updated_at", S), f("location", S),
    f("geojson", _s(f("type", S), f("coordinates", ArrayType(D)))),
    f("positional_accuracy", L), f("public_positional_accuracy", L), f("geoprivacy", S),
    f("taxon_geoprivacy", S), f("obscured", B), f("place_guess", S), f("license_code", S),
    f("captive", B), f("mappable", B), f("spam", B), f("identifications_count", L),
    f("num_identification_agreements", L), f("num_identification_disagreements", L),
    f("comments_count", L), f("faves_count", L), f("cached_votes_total", L),
    f("owners_identification_from_vision", B), f("oauth_application_id", L), f("site_id", L),
    f("uri", S), f("place_ids", ArrayType(L)),
    f("photos", ArrayType(_s(f("id", L), f("license_code", S), f("attribution", S), f("url", S),
                             f("original_dimensions", _s(f("width", L), f("height", L))),
                             f("hidden", B)))),
    f("observation_photos", ArrayType(_s(f("id", L), f("uuid", S), f("photo_id", L),
                                         f("position", L)))),
    f("sounds", ArrayType(_s(f("id", L), f("license_code", S), f("attribution", S),
                             f("file_url", S), f("file_content_type", S), f("subtype", S),
                             f("native_sound_id", S), f("hidden", B)))),
    f("observation_sounds", ArrayType(_s(f("id", L), f("uuid", S),
                                         f("sound", _s(f("id", L)))))),
    f("identifications", ArrayType(_s(
        f("id", L), f("uuid", S), f("user", USER), f("taxon", TAXON_NESTED), f("taxon_id", L),
        f("previous_observation_taxon_id", L), f("category", S), f("current", B),
        f("own_observation", B), f("disagreement", B), f("vision", B), f("hidden", B),
        f("body", S), f("created_at", S)))),
    f("annotations", ArrayType(_s(f("uuid", S), f("controlled_attribute_id", L),
                                  f("controlled_value_id", L), f("user_id", L), f("user", USER),
                                  f("vote_score", L)))),
    f("comments", ArrayType(_s(f("id", L), f("uuid", S), f("user", USER), f("body", S),
                               f("created_at", S), f("hidden", B)))),
    f("project_observations", ArrayType(_s(f("id", L), f("uuid", S),
                                           f("project", _s(f("id", L))), f("user_id", L)))),
    f("ofvs", ArrayType(_s(f("id", L), f("uuid", S), f("field_id", L), f("name", S),
                           f("value", S), f("datatype", S), f("user_id", L), f("user", USER)))),
)

CONSERVATION_STATUS = _s(f("id", L), f("taxon_id", L), f("place", PLACE_REF), f("status", S),
                         f("iucn", L), f("authority", S), f("geoprivacy", S), f("url", S),
                         f("created_at", S), f("updated_at", S))

TAXON = _s(*TAXON_CORE_FIELDS, f("english_common_name", S),
           f("establishment_means", _s(f("establishment_means", S), f("place", _s(f("id", L))))),
           f("conservation_statuses", ArrayType(CONSERVATION_STATUS)),
           f("ancestors", ArrayType(TAXON_NESTED)))

PLACE = _s(f("id", L), f("uuid", S), f("name", S), f("display_name", S), f("slug", S),
           f("place_type", L), f("admin_level", L), f("ancestor_place_ids", ArrayType(L)),
           f("bbox_area", D),
           f("bounding_box_geojson", _s(f("type", S),
                                        f("coordinates", ArrayType(ArrayType(ArrayType(D)))))))

SCHEMAS = {"observations": OBSERVATION, "taxa": TAXON, "places": PLACE}

# Top-level fields seen in Phase 1/3 that Silver deliberately does not load (kept in Bronze).
KNOWN_IGNORED = {
    "observations": {
        "created_at_details", "created_time_zone", "faves", "flags", "ident_taxon_ids",
        "identification_disagreements_count", "identifications_most_agree",
        "identifications_most_disagree", "identifications_some_agree", "map_scale",
        "non_owner_ids", "observed_on_details", "outlinks", "preferences", "project_ids",
        "project_ids_with_curator_id", "project_ids_without_curator_id", "quality_metrics",
        "reviewed_by", "tags", "time_zone", "time_zone_offset", "votes"},
    "taxa": {
        "atlas_id", "children", "complete_rank", "complete_species_count", "conservation_status",
        "current_synonymous_taxon_ids", "default_photo", "flag_counts", "listed_taxa",
        "listed_taxa_count", "photos_locked", "preferred_establishment_means", "provisional",
        "taxon_changes_count", "taxon_photos", "taxon_schemes_count", "vision",
        "wikipedia_summary", "min_species_ancestry", "min_species_taxon_id", "created_at",
        "universal_search_rank", "endemic", "native", "introduced", "threatened"},
    "places": {"geometry_geojson", "location"},
}

# Bronze-side helper columns added by the reader
META_FIELDS = [f("_source_file_path", S), f("_fetched_at", S), f("_corrupt_record", S)]


def with_meta(schema: StructType) -> StructType:
    return StructType(schema.fields + META_FIELDS)


def declared_fields(entity: str) -> set[str]:
    return {fld.name for fld in SCHEMAS[entity].fields}
