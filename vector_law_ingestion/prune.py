"""Keep each granule's points on both Qdrant targets equal to what the writer just produced."""
import os

import httpx


def _collection() -> str:
    return os.environ.get("QDRANT_COLLECTION", "vector_law")


def _targets():
    return (
        (os.environ["QDRANT_URL"], os.environ["QDRANT_API_KEY"]),
        (os.environ["QDRANT_HOME_URL"], os.environ["QDRANT_HOME_API_KEY"]),
    )


def prune_granule(package_id: str, granule_id: str, keep_ids: list[str]) -> None:
    """Delete this granule's points whose IDs are not in keep_ids, on both targets.

    An empty keep_ids means the granule now has zero chunks, so every point for it is removed.
    Raises on any HTTP error so the caller fails the package instead of continuing.
    """
    selector = {"must": [
        {"key": "packageId", "match": {"value": package_id}},
        {"key": "granuleId", "match": {"value": granule_id}},
    ]}
    if keep_ids:
        selector["must_not"] = [{"has_id": list(keep_ids)}]
    for base, key in _targets():
        with httpx.Client(timeout=120,
                          headers={"api-key": key, "ngrok-skip-browser-warning": "1"}) as c:
            r = c.post(f"{base}/collections/{_collection()}/points/delete",
                       params={"wait": "true"}, json={"filter": selector})
        r.raise_for_status()