from __future__ import annotations

from typing import Any

import httpx
from qdrant_client import AsyncQdrantClient, models

from .logsafe import safe
from .util import FatalError, gather_strict, retry

PAYLOAD_INDEXES = (("packageId", "keyword"), ("granuleId", "keyword"), ("chunkIndex", "integer"), ("year", "integer"))
NGROK_HEADER = {"ngrok-skip-browser-warning": "1"}


class VectorStoreError(FatalError):
    """A vector store is unreachable or inconsistent. Stop the run; the next run resumes."""


def _cloud_filter(package_id: str, granule_id: str, gte: int | None) -> models.Filter:
    must = [
        models.FieldCondition(key="packageId", match=models.MatchValue(value=package_id)),
        models.FieldCondition(key="granuleId", match=models.MatchValue(value=granule_id)),
    ]
    if gte is not None:
        must.append(models.FieldCondition(key="chunkIndex", range=models.Range(gte=gte)))
    return models.Filter(must=must)


def _rest_filter(package_id: str, granule_id: str, gte: int | None) -> dict[str, Any]:
    must: list[dict[str, Any]] = [
        {"key": "packageId", "match": {"value": package_id}},
        {"key": "granuleId", "match": {"value": granule_id}},
    ]
    if gte is not None:
        must.append({"key": "chunkIndex", "range": {"gte": gte}})
    return {"must": must}


class CloudTarget:
    label = "Cloud"

    def __init__(self, url: str, api_key: str) -> None:
        self._client = AsyncQdrantClient(url=url, api_key=api_key, timeout=120, prefer_grpc=False)

    async def collection_names(self) -> set[str]:
        return {item.name for item in (await self._client.get_collections()).collections}

    async def create_collection(self, name: str, dim: int) -> None:
        await self._client.create_collection(
            collection_name=name,
            vectors_config=models.VectorParams(size=dim, distance=models.Distance.COSINE))

    async def vector_size(self, name: str) -> int:
        info = await self._client.get_collection(collection_name=name)
        return int(info.config.params.vectors.size)

    async def create_index(self, name: str, field: str, schema: str) -> None:
        await self._client.create_payload_index(
            collection_name=name, field_name=field, field_schema=models.PayloadSchemaType(schema))

    async def upsert(self, name: str, points: list[dict]) -> None:
        await self._client.upsert(
            collection_name=name, points=[models.PointStruct(**point) for point in points], wait=True)

    async def delete(self, name: str, package_id: str, granule_id: str, gte: int | None) -> None:
        await self._client.delete(
            collection_name=name,
            points_selector=models.FilterSelector(filter=_cloud_filter(package_id, granule_id, gte)),
            wait=True)

    async def close(self) -> None:
        await self._client.close()


class HomeTarget:
    label = "Home"

    def __init__(self, url: str, api_key: str) -> None:
        self._base = url.rstrip("/")
        self._http = httpx.AsyncClient(
            headers={"api-key": api_key, "Accept": "application/json",
                     "Content-Type": "application/json", **NGROK_HEADER},
            timeout=httpx.Timeout(120.0, connect=15.0),
            follow_redirects=False,
            trust_env=False,
        )

    async def _call(self, method: str, path: str, **kwargs: Any) -> Any:
        response = await self._http.request(method, f"{self._base}{path}", **kwargs)
        response.raise_for_status()
        return response.json()

    async def collection_names(self) -> set[str]:
        data = await self._call("GET", "/collections")
        return {item["name"] for item in data["result"]["collections"]}

    async def create_collection(self, name: str, dim: int) -> None:
        await self._call("PUT", f"/collections/{name}",
                         json={"vectors": {"size": dim, "distance": "Cosine"}})

    async def vector_size(self, name: str) -> int:
        data = await self._call("GET", f"/collections/{name}")
        return int(data["result"]["config"]["params"]["vectors"]["size"])

    async def create_index(self, name: str, field: str, schema: str) -> None:
        await self._call("PUT", f"/collections/{name}/index", params={"wait": "true"},
                         json={"field_name": field, "field_schema": schema})

    async def upsert(self, name: str, points: list[dict]) -> None:
        await self._call("PUT", f"/collections/{name}/points", params={"wait": "true"},
                         json={"points": points})

    async def delete(self, name: str, package_id: str, granule_id: str, gte: int | None) -> None:
        await self._call("POST", f"/collections/{name}/points/delete", params={"wait": "true"},
                         json={"filter": _rest_filter(package_id, granule_id, gte)})

    async def close(self) -> None:
        await self._http.aclose()


class VectorStores:
    """Writes every change to both Cloud and Home. Either failing aborts the window, so nothing is marked done."""

    def __init__(self, collection: str, targets: list) -> None:
        self.collection = collection
        self.targets = targets

    @classmethod
    async def open(cls, cfg) -> "VectorStores":
        targets = [CloudTarget(cfg.qdrant_cloud_url, cfg.qdrant_cloud_api_key),
                   HomeTarget(cfg.qdrant_home_url, cfg.qdrant_home_api_key)]
        stores = cls(cfg.qdrant_collection, targets)
        try:
            await stores._prepare(cfg.embedding_dim)
        except BaseException:
            await stores.close()
            raise
        return stores

    async def _wrap(self, label: str, target, operation):
        try:
            return await retry(operation, attempts=4, label=f"{label} on {target.label}")
        except FatalError:
            raise
        except Exception as exc:
            raise VectorStoreError(
                f"{label} failed on {target.label}: {type(exc).__name__}: {safe(exc)[:300]}") from None

    async def _prepare(self, dim: int) -> None:
        async def setup(target) -> None:
            async def ensure():
                if self.collection not in await target.collection_names():
                    await target.create_collection(self.collection, dim)
                size = await target.vector_size(self.collection)
                if size != dim:
                    raise VectorStoreError(
                        f"{target.label} collection '{self.collection}' has dim {size}, expected {dim}")
                for field, schema in PAYLOAD_INDEXES:
                    await target.create_index(self.collection, field, schema)
            await self._wrap("setup", target, ensure)

        await gather_strict(setup(target) for target in self.targets)

    async def upsert(self, points: list[dict]) -> None:
        async def write(target):
            await self._wrap("upsert", target, lambda: target.upsert(self.collection, points))
        await gather_strict(write(target) for target in self.targets)

    async def delete(self, package_id: str, granule_id: str, gte: int | None) -> None:
        async def remove(target):
            await self._wrap("delete", target,
                             lambda: target.delete(self.collection, package_id, granule_id, gte))
        await gather_strict(remove(target) for target in self.targets)

    async def close(self) -> None:
        for target in self.targets:
            try:
                await target.close()
            except Exception:
                pass