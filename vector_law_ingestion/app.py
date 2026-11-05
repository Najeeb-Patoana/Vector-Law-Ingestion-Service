import argparse
import asyncio
import hashlib
import html
import json
import logging
import os
import re
from collections import defaultdict
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from typing import Any
from urllib.parse import urlencode, urlparse
from uuid import uuid4

import httpx
from dotenv import load_dotenv
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import ReturnDocument, UpdateOne
from qdrant_client import AsyncQdrantClient, models

load_dotenv()
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
LOGGER = logging.getLogger("vector_law_ingestion")

TARGET_CHARS = 2048
OVERLAP_CHARS = 400
MIN_CHARS = 120
PACKAGE_ID = re.compile(r"^USCODE-(\d{4})-title\d+$")


@dataclass(frozen=True)
class Settings:
    mongodb_uri: str
    mongodb_database: str
    govinfo_api_key: str
    govinfo_base_url: str
    qdrant_url: str
    qdrant_api_key: str
    qdrant_home_url: str
    qdrant_home_api_key: str
    qdrant_collection: str
    embedding_url: str
    embedding_api_key: str
    embedding_model: str
    embedding_dim: int
    embedding_batch_size: int
    fetch_concurrency: int
    embedding_concurrency: int
    qdrant_batch_size: int


@lru_cache
def settings() -> Settings:
    return Settings(
        mongodb_uri=os.getenv("MONGODB_URI", ""),
        mongodb_database=os.getenv("MONGODB_DATABASE", "vector_law_ingestion"),
        govinfo_api_key=os.getenv("GOVINFO_API_KEY", ""),
        govinfo_base_url=os.getenv("GOVINFO_BASE_URL", "https://api.govinfo.gov"),
        qdrant_url=os.getenv("QDRANT_URL", ""),
        qdrant_api_key=os.getenv("QDRANT_API_KEY", ""),
        qdrant_home_url=os.getenv("QDRANT_HOME_URL", ""),
        qdrant_home_api_key=os.getenv("QDRANT_HOME_API_KEY", ""),
        qdrant_collection=os.getenv("QDRANT_COLLECTION", "vector_law"),
        embedding_url=os.getenv("QWEN_EMBEDDING_URL", ""),
        embedding_api_key=os.getenv("QWEN_EMBEDDING_API_KEY", ""),
        embedding_model=os.getenv("QWEN_EMBEDDING_MODEL", "Qwen/Qwen3-Embedding-4B"),
        embedding_dim=int(os.getenv("EMBEDDING_DIM", "2560")),
        embedding_batch_size=int(os.getenv("EMBEDDING_BATCH_SIZE", "8")),
        fetch_concurrency=int(os.getenv("GOVINFO_FETCH_CONCURRENCY", "8")),
        embedding_concurrency=int(os.getenv("EMBEDDING_CONCURRENCY", "2")),
        qdrant_batch_size=int(os.getenv("QDRANT_BATCH_SIZE", "100")),
    )


mongo_client: AsyncIOMotorClient | None = None
database = None


def now() -> datetime:
    return datetime.now(timezone.utc)


async def db_init() -> None:
    global mongo_client, database
    config = settings()
    if not config.mongodb_uri:
        raise RuntimeError("MONGODB_URI is required")
    mongo_client = AsyncIOMotorClient(config.mongodb_uri, serverSelectionTimeoutMS=10000)
    await mongo_client.admin.command("ping")
    database = mongo_client[config.mongodb_database]
    await database.ingestion_documents.create_index([("package_id", 1), ("document_id", 1)], unique=True)
    await database.ingestion_packages.create_index("status")
    await database.ingestion_jobs.create_index("started_at")


async def db_close() -> None:
    if mongo_client:
        mongo_client.close()


@asynccontextmanager
async def lock():
    if database is None:
        raise RuntimeError("MongoDB is not initialized")
    owner = str(uuid4())
    collection = database.ingestion_locks
    lease_until = now() + timedelta(minutes=45)
    acquired = await collection.find_one_and_update(
        {"_id": "govinfo", "$or": [{"lease_until": {"$lte": now()}}, {"lease_until": {"$exists": False}}]},
        {"$set": {"owner": owner, "lease_until": lease_until}},
        upsert=False,
        return_document=ReturnDocument.AFTER,
    )
    if acquired is None:
        try:
            await collection.insert_one({"_id": "govinfo", "owner": owner, "lease_until": lease_until})
            acquired = {"owner": owner}
        except Exception:
            acquired = None
    heartbeat = None
    if acquired:
        async def renew():
            while True:
                await asyncio.sleep(300)
                await collection.update_one(
                    {"_id": "govinfo", "owner": owner},
                    {"$set": {"lease_until": now() + timedelta(minutes=45)}},
                )
        heartbeat = asyncio.create_task(renew())
    try:
        yield acquired is not None
    finally:
        if heartbeat:
            heartbeat.cancel()
        if acquired:
            await collection.delete_one({"_id": "govinfo", "owner": owner})


async def package_completed(package_id: str) -> bool:
    return await database.ingestion_packages.find_one(
        {"_id": package_id, "status": "completed"}, {"_id": 1}
    ) is not None


async def document_current(package_id: str, document_id: str, content_version: str) -> bool:
    return await database.ingestion_documents.find_one({
        "package_id": package_id, "document_id": document_id,
        "content_version": content_version, "status": "completed",
    }, {"_id": 1}) is not None


async def save_document(package_id: str, document_id: str, content_version: str, status: str,
                        chunk_count: int = 0, failure: str | None = None) -> None:
    await database.ingestion_packages.update_one(
        {"_id": package_id},
        {"$set": {"source": "govinfo", "status": "in_progress", "updated_at": now()}},
        upsert=True,
    )
    await database.ingestion_documents.update_one(
        {"package_id": package_id, "document_id": document_id},
        {"$set": {
            "content_version": content_version, "status": status, "chunk_count": chunk_count,
            "failure": failure, "completed_at": now() if status == "completed" else None,
            "updated_at": now(),
        }},
        upsert=True,
    )


async def save_package(package_id: str, year: int, status: str, error: str | None = None) -> None:
    await database.ingestion_packages.update_one(
        {"_id": package_id},
        {"$set": {
            "source": "govinfo", "edition_year": year, "status": status,
            "last_error": error, "updated_at": now(),
        }},
        upsert=True,
    )


async def seed_completed_packages(packages: list[tuple[str, int]]) -> int:
    if database is None:
        raise RuntimeError("MongoDB is not initialized")
    result = await database.ingestion_packages.bulk_write([
        UpdateOne(
            {"_id": package_id},
            {"$set": {
                "source": "govinfo", "edition_year": year, "status": "completed",
                "last_error": None, "updated_at": now(),
            }},
            upsert=True,
        )
        for package_id, year in packages
    ], ordered=False)
    return result.matched_count + result.upserted_count


class GovInfoClient:
    def __init__(self) -> None:
        config = settings()
        self.base_url = config.govinfo_base_url.rstrip("/")
        self.api_key = config.govinfo_api_key
        self.limiter = asyncio.Semaphore(config.fetch_concurrency)
        self.client = httpx.AsyncClient(timeout=httpx.Timeout(60.0, connect=10.0))

    async def close(self) -> None:
        await self.client.aclose()

    def url(self, path: str, **params: str) -> str:
        params["api_key"] = self.api_key
        return f"{self.base_url}/{path.lstrip('/')}?" + urlencode(params)

    async def get(self, url: str) -> dict[str, Any] | str:
        async with self.limiter:
            for attempt in range(5):
                try:
                    response = await self.client.get(url)
                    response.raise_for_status()
                    return response.text if "text/html" in response.headers.get("content-type", "") else response.json()
                except httpx.HTTPError:
                    if attempt == 4:
                        raise
                    status = locals().get("response").status_code if "response" in locals() else None
                    await asyncio.sleep((5 if status == 429 else 2) * (attempt + 1))
        raise RuntimeError("GovInfo request failed")

    async def packages(self) -> list[dict]:
        url = self.url("/collections/USCODE/1994-01-01T00:00:00Z", pageSize="1000", offsetMark="*")
        packages = []
        while url:
            data = await self.get(url)
            packages.extend(data.get("packages", []))
            url = data.get("nextPage")
            if url:
                url += f"&api_key={self.api_key}"
        return list({item["packageId"]: item for item in packages if item.get("packageId")}.values())

    async def granules(self, package_id: str) -> list[dict]:
        url = self.url(f"/packages/{package_id}/granules", offsetMark="*", pageSize="100")
        result = []
        while url:
            data = await self.get(url)
            result.extend(item for item in data.get("granules", []) if item.get("granuleClass") == "LEAF")
            url = data.get("nextPage")
            if url:
                url += f"&api_key={self.api_key}"
        return result

    async def html(self, package_id: str, granule_id: str) -> str:
        return str(await self.get(self.url(f"/packages/{package_id}/granules/{granule_id}/htm")))


def clean_html(value: str) -> str:
    value = re.sub(r"<br\s*/?>|</p>|</h[1-6]>|</li>", "\n", value, flags=re.I)
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", "", value))).strip()


def citation(value: str, granule_id: str) -> str:
    for pattern in (r"<!--\s*expcite:(.+?)-->", r"<!--\s*itempath:(.+?)-->"):
        match = re.search(pattern, value)
        if match:
            return match.group(1).replace("!@!", " > ").strip()
    return granule_id


def version(granule: dict) -> str:
    value = {key: granule.get(key) for key in ("dateIssued", "lastModified", "updateDate", "revision", "granuleId")}
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def chunk_text(text: str) -> list[str]:
    if not isinstance(text, str) or not text:
        return []
    flat = re.sub(r"[ \t]+", " ", re.sub(r"\n{3,}", "\n\n", text.replace("\r\n", "\n"))).strip()
    if len(flat) < MIN_CHARS:
        return [flat] if flat else []
    chunks = []
    start = 0
    while start < len(flat):
        raw_end = start + TARGET_CHARS
        part = flat[start:raw_end]
        if raw_end < len(flat):
            para = part.rfind("\n\n")
            if para > OVERLAP_CHARS:
                part = part[:para]
            else:
                matches = list(re.finditer(r"[.!?][^.!?]*$", part))
                if matches and matches[-1].start() > OVERLAP_CHARS:
                    part = part[:matches[-1].end()]
        part = part.strip()
        if len(part) >= MIN_CHARS:
            chunks.append(part)
        start += TARGET_CHARS - OVERLAP_CHARS
    return chunks


async def embed(texts: list[str]) -> list[list[float]]:
    config = settings()
    if not config.embedding_url:
        raise RuntimeError("QWEN_EMBEDDING_URL is not configured")
    headers = {"Content-Type": "application/json"}
    if config.embedding_api_key:
        headers["Authorization"] = f"Bearer {config.embedding_api_key}"
    body = {"model": config.embedding_model, "input": texts, "encoding_format": "float", "input_type": "document"}
    async with httpx.AsyncClient(timeout=httpx.Timeout(300.0, connect=15.0)) as client:
        for attempt in range(5):
            try:
                response = await client.post(config.embedding_url, headers=headers, json=body)
                response.raise_for_status()
                items = sorted(response.json()["data"], key=lambda item: item["index"])
                vectors = [item["embedding"] for item in items]
                if len(vectors) != len(texts) or any(len(vector) != config.embedding_dim for vector in vectors):
                    raise RuntimeError("Embedding response validation failed")
                return vectors
            except (httpx.HTTPError, KeyError, TypeError, ValueError, RuntimeError):
                if attempt == 4:
                    raise
                await asyncio.sleep(3 * (attempt + 1))
    raise RuntimeError("Embedding request failed")


def deterministic_id(document_id: str, chunk_index: int) -> str:
    digest = hashlib.md5(f"{document_id}:{chunk_index}".encode(), usedforsecurity=False).hexdigest()
    return f"{digest[:8]}-{digest[8:12]}-4{digest[13:16]}-{(int(digest[16], 16) & 0x3 | 0x8):x}{digest[17:20]}-{digest[20:32]}"


@dataclass
class Target:
    label: str
    client: object


class HomeClient:
    def __init__(self, url: str, api_key: str):
        self.base_url = url.rstrip("/")
        self.http = httpx.AsyncClient(
            headers={"api-key": api_key, "Accept": "application/json", "Content-Type": "application/json"},
            timeout=httpx.Timeout(120.0), follow_redirects=False, trust_env=False,
        )

    async def request(self, method: str, path: str, **kwargs):
        response = await self.http.request(method, f"{self.base_url}{path}", **kwargs)
        response.raise_for_status()
        return response.json()

    async def collections(self):
        return await self.request("GET", "/collections")

    async def create(self, name: str, size: int):
        return await self.request("PUT", f"/collections/{name}", json={"vectors": {"size": size, "distance": "Cosine"}})

    async def upsert(self, name: str, points: list[models.PointStruct]):
        return await self.request("PUT", f"/collections/{name}/points", params={"wait": "true"},
                                  json={"points": [point.model_dump(mode="json") for point in points]})

    async def delete(self, name: str, selector: dict):
        return await self.request("POST", f"/collections/{name}/points/delete",
                                  params={"wait": "true"}, json={"filter": selector})

    async def close(self):
        await self.http.aclose()


async def qdrant_targets() -> list[Target]:
    config = settings()
    result = []
    if config.qdrant_url:
        result.append(Target("Cloud", AsyncQdrantClient(url=config.qdrant_url, api_key=config.qdrant_api_key,
                                                        timeout=120, prefer_grpc=False)))
    if config.qdrant_home_url:
        result.append(Target("Home", HomeClient(config.qdrant_home_url, config.qdrant_home_api_key)))
    return result


async def qdrant_initialize() -> list[Target]:
    config = settings()
    result = await qdrant_targets()
    if len(result) != 2:
        raise RuntimeError("Both QDRANT_URL and QDRANT_HOME_URL are required")
    for target in result:
        collections = await (target.client.collections() if isinstance(target.client, HomeClient)
                             else target.client.get_collections())
        names = ({item["name"] for item in collections["result"]["collections"]}
                 if isinstance(target.client, HomeClient) else {item.name for item in collections.collections})
        if config.qdrant_collection not in names:
            if isinstance(target.client, HomeClient):
                await target.client.create(config.qdrant_collection, config.embedding_dim)
            else:
                await target.client.create_collection(config.qdrant_collection,
                                                      models.VectorParams(size=config.embedding_dim,
                                                                           distance=models.Distance.COSINE))
    return result


async def qdrant_upsert(targets: list[Target], points: list[models.PointStruct]) -> None:
    config = settings()
    async def write(target: Target):
        if isinstance(target.client, HomeClient):
            await target.client.upsert(config.qdrant_collection, points)
        else:
            await target.client.upsert(config.qdrant_collection, points=points, wait=True)
    await asyncio.gather(*(write(target) for target in targets))


async def qdrant_delete_obsolete(targets: list[Target], package_id: str, granule_id: str, first_index: int):
    config = settings()
    selector = {"must": [
        {"key": "packageId", "match": {"value": package_id}},
        {"key": "granuleId", "match": {"value": granule_id}},
        {"key": "chunkIndex", "range": {"gte": first_index}},
    ]}
    for target in targets:
        if isinstance(target.client, HomeClient):
            await target.client.delete(config.qdrant_collection, selector)
        else:
            await target.client.delete(
                collection_name=config.qdrant_collection,
                points_selector=models.FilterSelector(filter=models.Filter(must=[
                    models.FieldCondition(key="packageId", match=models.MatchValue(value=package_id)),
                    models.FieldCondition(key="granuleId", match=models.MatchValue(value=granule_id)),
                    models.FieldCondition(key="chunkIndex", range=models.Range(gte=first_index)),
                ])), wait=True)


async def qdrant_close(targets: list[Target]):
    for target in targets:
        await target.client.close()


def year_of(package: dict) -> int | None:
    if package.get("editionYear"):
        return int(package["editionYear"])
    try:
        return int(package.get("packageId", "").split("-")[1])
    except (IndexError, ValueError):
        return None


async def ingest_packages(year: int, packages: list[dict], client: GovInfoClient,
                          targets: list[Target]) -> dict[str, int]:
    config = settings()
    totals = {"discovered_count": 0, "processed_count": 0, "skipped_count": 0, "failed_count": 0}
    for package in packages:
        package_id = package["packageId"]
        if await package_completed(package_id):
            print(f"[ingestion] skip completed package={package_id}", flush=True)
            continue
        await save_package(package_id, year, "in_progress")
        granules = await client.granules(package_id)
        totals["discovered_count"] += len(granules)
        pending = [item for item in granules if not await document_current(package_id, item["granuleId"], version(item))]
        totals["skipped_count"] += len(granules) - len(pending)
        fetch_sem = asyncio.Semaphore(config.fetch_concurrency)

        async def fetch(granule):
            granule_id = granule["granuleId"]
            content_version = version(granule)
            async with fetch_sem:
                try:
                    raw = await client.html(package_id, granule_id)
                    text = clean_html(raw)
                    title = granule.get("title", "")
                    chunks = chunk_text(f"{title}\n\n{text}" if title else text) if len(text) >= 80 else []
                    metadata = {"documentType": "Federal Statute (US Code)", "citation": citation(raw, granule_id),
                                "heading": title, "packageId": package_id, "granuleId": granule_id, "year": year,
                                "totalChunks": len(chunks), "source": "GovInfo USCODE"}
                    return granule_id, content_version, [(chunk, {**metadata, "chunkIndex": index})
                                                         for index, chunk in enumerate(chunks)]
                except Exception as exc:
                    await save_document(package_id, granule_id, content_version, "failed",
                                        failure=f"{type(exc).__name__}: {str(exc)[:500]}")
                    return granule_id, content_version, exc

        fetched = await asyncio.gather(*(fetch(item) for item in pending))
        work, failures = [], []
        for granule_id, content_version, result in fetched:
            if isinstance(result, Exception):
                failures.append(granule_id)
            elif not result:
                await save_document(package_id, granule_id, content_version, "completed")
            else:
                work.extend((granule_id, text, metadata, content_version) for text, metadata in result)

        batches = [work[offset:offset + config.embedding_batch_size]
                   for offset in range(0, len(work), config.embedding_batch_size)]
        semaphore = asyncio.Semaphore(config.embedding_concurrency)

        async def embed_batch(batch):
            async with semaphore:
                vectors = await embed([item[1] for item in batch])
            return [models.PointStruct(id=deterministic_id(f"govinfo-{granule_id}-chunk-{metadata['chunkIndex']}", 0),
                                       vector=vector, payload={**metadata, "text": text})
                    for (granule_id, text, metadata, _), vector in zip(batch, vectors)]

        points = [point for batch in await asyncio.gather(*(embed_batch(batch) for batch in batches)) for point in batch]
        for offset in range(0, len(points), config.qdrant_batch_size):
            await qdrant_upsert(targets, points[offset:offset + config.qdrant_batch_size])

        completed = defaultdict(lambda: ["", 0])
        for granule_id, _, _, content_version in work:
            completed[granule_id] = [content_version, completed[granule_id][1] + 1]
        for granule_id, (content_version, count) in completed.items():
            await qdrant_delete_obsolete(targets, package_id, granule_id, count)
            await save_document(package_id, granule_id, content_version, "completed", count)
        totals["processed_count"] += len(pending) - len(failures)
        if failures:
            totals["failed_count"] += len(failures)
            await save_package(package_id, year, "failed", f"Failed granules: {', '.join(failures)}")
            raise RuntimeError(f"Package {package_id} has failed granules")
        await save_package(package_id, year, "completed")
    return totals


async def run() -> dict[str, int | bool]:
    config = settings()
    if not config.govinfo_api_key:
        raise RuntimeError("GOVINFO_API_KEY is required")
    async with lock() as acquired:
        if not acquired:
            return {"acquired": False, "discovered_count": 0, "processed_count": 0,
                    "skipped_count": 0, "failed_count": 0}
        targets = await qdrant_initialize()
        client = GovInfoClient()
        try:
            packages = await client.packages()
            grouped = defaultdict(list)
            for package in packages:
                if (year := year_of(package)) is not None:
                    grouped[year].append(package)
            totals = {"discovered_count": 0, "processed_count": 0, "skipped_count": 0, "failed_count": 0}
            for year in sorted(grouped, reverse=True):
                result = await ingest_packages(year, sorted(grouped[year], key=lambda item: item["packageId"]),
                                               client, targets)
                for key in totals:
                    totals[key] += result[key]
            return {"acquired": True, **totals}
        finally:
            await client.close()
            await qdrant_close(targets)


def readiness_url() -> str:
    value = os.getenv("SCHEDULER_READINESS_URL", "")
    parsed = urlparse(value)
    if parsed.scheme != "https" or not parsed.netloc:
        raise RuntimeError("SCHEDULER_READINESS_URL must be an HTTPS URL")
    return value


def service_readiness_urls() -> list[str]:
    urls = [
        os.getenv("SCHEDULER_EMBEDDING_READINESS_URL", ""),
        os.getenv("SCHEDULER_QDRANT_READINESS_URL", ""),
    ]
    for value in urls:
        parsed = urlparse(value)
        if parsed.scheme != "https" or not parsed.netloc:
            raise RuntimeError("Scheduler service readiness URLs must be HTTPS URLs")
    return urls


async def scheduled_run() -> int:
    async with httpx.AsyncClient(timeout=httpx.Timeout(15.0, connect=5.0), follow_redirects=False) as client:
        for delay in (0, 600, 1200):
            if delay:
                await asyncio.sleep(delay)
            urls = [readiness_url(), *service_readiness_urls()]
            if all(await ready(client, url) for url in urls):
                break
        else:
            return 0
    await run()
    return 0


async def ready(client: httpx.AsyncClient, url: str) -> bool:
    try:
        response = await client.get(url)
        healthy = 200 <= response.status_code < 300
        if not healthy:
            LOGGER.warning("Readiness check failed: %s returned HTTP %s", url, response.status_code)
        return healthy
    except httpx.HTTPError:
        LOGGER.warning("Readiness check failed: %s", url, exc_info=True)
        return False


async def main(scheduled: bool = False):
    await db_init()
    try:
        return await run() if not scheduled else await scheduled_run()
    finally:
        await db_close()


def cli() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scheduled", action="store_true")
    args = parser.parse_args()
    asyncio.run(main(scheduled=args.scheduled))


if __name__ == "__main__":
    cli()
