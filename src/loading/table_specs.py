"""Silver table specifications shared by the Spark transforms and the SQL merge.

`columns` are the business columns (everything except the technical columns). The merge
order is the FK order: shared parents first, then observations, then observation children.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

TECH_STAGED = ["source_updated_at", "source_file_path", "record_hash"]


@dataclass(frozen=True)
class TableSpec:
    name: str
    pk: tuple[str, ...]
    columns: tuple[str, ...]                     # business columns, pk included
    sync_key: Optional[str] = None               # child sync: delete children missing in new version
    sync_parent: Optional[str] = None            # 'observations' | 'taxa' | 'taxa_enriched'
    enrichment_columns: tuple[str, ...] = ()     # taxa only
    stub_table: bool = False                     # can receive placeholder rows
    hash_exclude: tuple[str, ...] = ("is_stub",)

    @property
    def hash_columns(self) -> list[str]:
        excl = set(self.hash_exclude) | set(self.enrichment_columns) | {
            "is_enriched", "enriched_at"}
        return [c for c in self.columns if c not in excl]

    @property
    def staged_columns(self) -> list[str]:
        extra = ["enrichment_hash"] if self.enrichment_columns else []
        return list(self.columns) + TECH_STAGED + extra


def _t(name, pk, cols, **kw) -> TableSpec:
    pk = (pk,) if isinstance(pk, str) else tuple(pk)
    return TableSpec(name, pk, tuple(cols.split()), **kw)


SPECS: dict[str, TableSpec] = {s.name: s for s in [
    _t("users", "user_id", "user_id login name orcid user_created_at observations_count "
       "identifications_count species_count is_suspended is_spam site_id is_stub", stub_table=True),
    _t("places", "place_id", "place_id place_uuid name display_name slug place_type admin_level "
       "ancestor_place_ids parent_place_id bbox_min_lat bbox_min_lon bbox_max_lat bbox_max_lon "
       "bbox_area is_brazil_admin is_stub", stub_table=True),
    _t("taxa", "taxon_id", "taxon_id name rank rank_level parent_id ancestry iconic_taxon_id "
       "iconic_taxon_name preferred_common_name_pt_br is_active is_extinct observations_count "
       "wikipedia_url english_common_name establishment_means_brazil iucn_status is_enriched "
       "enriched_at is_stub",
       enrichment_columns=("english_common_name", "establishment_means_brazil", "iucn_status"),
       stub_table=True),
    _t("projects", "project_id", "project_id title slug project_type is_stub", stub_table=True),
    _t("photos", "photo_id", "photo_id license_code attribution url_square url_template host "
       "original_width original_height is_hidden"),
    _t("sounds", "sound_id", "sound_id license_code attribution file_url file_content_type "
       "subtype native_sound_id is_hidden"),
    _t("taxon_ancestors", ("taxon_id", "ancestor_taxon_id"), "taxon_id ancestor_taxon_id depth",
       sync_key="taxon_id", sync_parent="taxa"),
    _t("taxon_conservation_statuses", "conservation_status_id",
       "conservation_status_id taxon_id place_id status iucn authority geoprivacy url "
       "source_created_at", sync_key="taxon_id", sync_parent="taxa_enriched"),
    _t("observations", "observation_id",
       "observation_id observation_uuid user_id taxon_id community_taxon_id quality_grade "
       "species_guess description observed_on observed_at observed_on_string observed_time_zone "
       "created_at latitude longitude positional_accuracy_m public_positional_accuracy_m "
       "geoprivacy taxon_geoprivacy is_obscured place_guess license_code is_captive is_mappable "
       "is_spam identifications_count num_identification_agreements "
       "num_identification_disagreements comments_count faves_count cached_votes_total "
       "owners_identification_from_vision oauth_application_id site_id uri"),
    _t("observation_photos", "observation_photo_id",
       "observation_photo_id observation_photo_uuid observation_id photo_id position",
       sync_key="observation_id", sync_parent="observations"),
    _t("observation_sounds", ("observation_id", "sound_id"),
       "observation_id sound_id observation_sound_id",
       sync_key="observation_id", sync_parent="observations"),
    _t("identifications", "identification_id",
       "identification_id identification_uuid observation_id user_id taxon_id "
       "previous_observation_taxon_id category is_current is_own_observation is_disagreement "
       "is_vision is_hidden body created_at", sync_key="observation_id", sync_parent="observations"),
    _t("observation_places", ("observation_id", "place_id"), "observation_id place_id",
       sync_key="observation_id", sync_parent="observations"),
    _t("annotations", "annotation_uuid",
       "annotation_uuid observation_id user_id controlled_attribute_id controlled_value_id "
       "vote_score", sync_key="observation_id", sync_parent="observations"),
    _t("comments", "comment_id", "comment_id comment_uuid observation_id user_id body created_at "
       "is_hidden", sync_key="observation_id", sync_parent="observations"),
    _t("observation_projects", "project_observation_id",
       "project_observation_id project_observation_uuid observation_id project_id "
       "added_by_user_id", sync_key="observation_id", sync_parent="observations"),
    _t("observation_field_values", "ofv_id",
       "ofv_id ofv_uuid observation_id field_id field_name value datatype user_id",
       sync_key="observation_id", sync_parent="observations"),
]}

MERGE_ORDER = ["users", "places", "taxa", "projects", "photos", "sounds", "taxon_ancestors",
               "taxon_conservation_statuses", "observations", "observation_photos",
               "identifications", "annotations", "comments", "observation_projects",
               "observation_sounds", "observation_places", "observation_field_values"]

# FK references that may point at rows not loaded yet -> placeholder ("stub") rows.
# (stub table, stub pk) <- list of (staging table, column)
STUB_REFERENCES: dict[str, list[tuple[str, str]]] = {
    "users": [("observations", "user_id"), ("identifications", "user_id"),
              ("comments", "user_id"), ("annotations", "user_id")],
    "taxa": [("observations", "taxon_id"), ("observations", "community_taxon_id"),
             ("identifications", "taxon_id"), ("taxon_ancestors", "ancestor_taxon_id"),
             ("taxon_ancestors", "taxon_id"), ("taxon_conservation_statuses", "taxon_id")],
    "places": [("observation_places", "place_id"), ("taxon_conservation_statuses", "place_id")],
    "projects": [("observation_projects", "project_id")],
}
STUB_PK = {"users": "user_id", "taxa": "taxon_id", "places": "place_id", "projects": "project_id"}
