"""Keyset pagination for /observations: order_by=id&order=asc + id_above (never `page`)."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterator, Optional

from .http_client import ApiResponse, InatClient


@dataclass
class Page:
    number: int            # 1-based, within this run
    response: ApiResponse
    id_above: int          # value sent in the request
    record_count: int
    min_id: Optional[int]
    max_id: Optional[int]
    total_results: Optional[int]
    is_last: bool


def iterate_id_pages(client: InatClient, path: str, base_params: dict, *,
                     start_id_above: int = 0, per_page: int = 200,
                     start_page_number: int = 1,
                     max_pages: Optional[int] = None) -> Iterator[Page]:
    """Yield pages until the API returns fewer results than the effective per_page.

    The effective per_page is the value the API echoes back (it silently caps at 200).
    """
    if "page" in base_params:
        raise ValueError("keyset pagination: do not pass `page`")
    id_above = start_id_above
    number = start_page_number
    pages = 0
    while True:
        params = {**base_params, "order_by": "id", "order": "asc", "per_page": per_page}
        if id_above:
            params["id_above"] = id_above
        resp = client.get(path, params)
        doc = resp.json()
        results = doc.get("results") or []
        ids = [r["id"] for r in results if isinstance(r, dict) and "id" in r]
        if ids and ids != sorted(ids):
            raise RuntimeError(f"ids not ascending in {resp.url}")
        if ids and min(ids) <= id_above:
            raise RuntimeError(f"id_above not honoured in {resp.url}")
        effective_pp = int(doc.get("per_page") or per_page)
        is_last = len(results) < effective_pp or not ids
        pages += 1
        if max_pages is not None and pages >= max_pages:
            is_last_for_run = True
        else:
            is_last_for_run = is_last
        yield Page(number=number, response=resp, id_above=id_above, record_count=len(results),
                   min_id=min(ids) if ids else None, max_id=max(ids) if ids else None,
                   total_results=doc.get("total_results"), is_last=is_last)
        if is_last_for_run:
            return
        id_above = max(ids)
        number += 1
