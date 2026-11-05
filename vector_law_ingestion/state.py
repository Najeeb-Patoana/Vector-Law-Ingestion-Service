"""MongoDB state: the run lease, package and granule bookkeeping.

Collections
  ingestion_locks      one document (_id = LOCK_ID) holding the lease
  ingestion_packages   _id = packageId; status, version, last_error
  ingestion_documents  one document per (package_id, document_id = granuleId)
  ingestion_jobs       one document per run, written by observe.Reporter

All datetimes are timezone-aware UTC (the client is created with tz_aware=True).
"""

from __future__ import annotations

import asyncio
import contextlib
import time
import uuid
from collections.abc import AsyncIterator, Iterable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import ASCENDING, DESCENDING, ReturnDocument, UpdateOne
from pymongo.errors import DuplicateKeyError

from .logsafe import safe
from .util import LOGGER, utcnow

LOCK_ID = "govinfo-ingestion"
LOCKS = "ingestion_locks"
PACKAGES = "ingestion_packages"
DOCUMENTS = "ingestion_documents"
JOBS = "ingestion_jobs"
SOURCE = "GovInfo USCODE"

GRANULE_STATUSES = frozenset({"completed", "failed", "dead"})
PACKAGE_STATUSES = frozenset({"completed", "partial", "failed"})


@dataclass(frozen=True)
class GranuleUpdate:
    granule_id: str
    content_version: str
    status: str
    chunk_count: int = 0
    attempts: int = 0
    failure: str | None = None

    def __post_init__(self) -> None:
        if self.status not in GRANULE_STATUSES:
            raise ValueError(f"invalid granule status: {self.status!r}")


class State:
    def __init__(self, client: AsyncIOMotorClient, database: str) -> None:
        self._client = client
        self.db = client[database]
        self.locks = self.db[LOCKS]
        self.packages = self.db[PACKAGES]
        self.documents = self.db[DOCUMENTS]
        self.jobs = self.db[JOBS]

    @classmethod
    async def connect(cls, uri: str, database: str) -> "State":
        client = AsyncIOMotorClient(uri, tz_aware=True, serverSelectionTimeoutMS=15_000)
        state = cls(client, database)
        try:
            await client.admin.command("ping")
            await state._create_indexes()
        except BaseException:
            client.close()
            raise
        return state

    async def _create_indexes(self) -> None:
        await self._ensure_index(
            self.documents,
            [("package_id", ASCENDING), ("document_id", ASCENDING)],
            unique=True,
            name="uniq_package_document",
        )
        await self._ensure_index(
            self.documents,
            [("package_id", ASCENDING), ("status", ASCENDING)],
            name="package_status",
        )
        await self._ensure_index(self.packages, [("status", ASCENDING)], name="status")
        await self._ensure_index(self.jobs, [("started_at", DESCENDING)], name="started_at")

    @staticmethod
    async def _ensure_index(collection: Any, keys: list[tuple[str, int]], **options: Any) -> None:
        requested_keys = dict(keys)
        requested_unique = bool(options.get("unique", False))
        async for existing in collection.list_indexes():
            if dict(existing.get("key", {})) != requested_keys:
                continue
            if bool(existing.get("unique", False)) != requested_unique:
                raise RuntimeError(
                    f"MongoDB index for {collection.name} has incompatible uniqueness"
                )
            return
        await collection.create_index(keys, **options)

    def close(self) -> None:
        self._client.close()

    # ------------------------------------------------------------------ lease

    @contextlib.asynccontextmanager
    async def lease(
        self, minutes: int = 15, heartbeat_seconds: float = 120.0
    ) -> AsyncIterator[asyncio.Event | None]:
        """Yield None if another run holds the lease; otherwise yield an Event
        that is set if the lease is lost while this run is working."""
        owner = uuid.uuid4().hex
        if not await self._acquire(owner, minutes):
            yield None
            return
        LOGGER.info("lease acquired (owner %s)", owner[:8])
        lost = asyncio.Event()
        beat = asyncio.create_task(
            self._heartbeat(owner, minutes, heartbeat_seconds, lost), name="lease-heartbeat"
        )
        try:
            yield lost
        finally:
            beat.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await beat
            await self._release(owner)

    async def _acquire(self, owner: str, minutes: int) -> bool:
        now = utcnow()
        try:
            await self.locks.find_one_and_update(
                {
                    "_id": LOCK_ID,
                    "$or": [
                        {"owner": None},
                        {"owner": ""},
                        {"lease_until": {"$lt": now}},
                    ],
                },
                {
                    "$set": {
                        "owner": owner,
                        "acquired_at": now,
                        "heartbeat_at": now,
                        "lease_until": now + timedelta(minutes=minutes),
                    }
                },
                upsert=True,
                return_document=ReturnDocument.AFTER,
            )
        except DuplicateKeyError:
            # The document exists and its lease is still live: held elsewhere.
            return False
        return True

    async def _heartbeat(
        self, owner: str, minutes: int, every: float, lost: asyncio.Event
    ) -> None:
        last_ok = time.monotonic()
        budget = minutes * 60 - 60  # renew with a minute to spare
        while True:
            await asyncio.sleep(every)
            now = utcnow()
            try:
                result = await self.locks.update_one(
                    {"_id": LOCK_ID, "owner": owner},
                    {
                        "$set": {
                            "lease_until": now + timedelta(minutes=minutes),
                            "heartbeat_at": now,
                        }
                    },
                )
            except Exception as exc:
                LOGGER.warning("lease heartbeat failed (%s); retrying", type(exc).__name__)
                if time.monotonic() - last_ok > budget:
                    LOGGER.error("lease could not be renewed in time; treating it as lost")
                    lost.set()
                    return
                continue
            if result.matched_count == 0:
                LOGGER.error("lease lost: another run took it or it expired")
                lost.set()
                return
            last_ok = time.monotonic()

    async def _release(self, owner: str) -> None:
        now = utcnow()
        try:
            await self.locks.update_one(
                {"_id": LOCK_ID, "owner": owner},
                {"$set": {"owner": "", "lease_until": now, "released_at": now}},
            )
            LOGGER.info("lease released")
        except Exception as exc:
            LOGGER.warning("could not release lease: %s", type(exc).__name__)

    # --------------------------------------------------------------- packages

    async def package_state(self, package_id: str) -> dict[str, Any] | None:
        return await self.packages.find_one({"_id": package_id})

    async def set_package(
        self,
        package_id: str,
        *,
        status: str,
        version: str | None = None,
        edition_year: int | None = None,
        last_error: str | None = None,
    ) -> None:
        if status not in PACKAGE_STATUSES:
            raise ValueError(f"invalid package status: {status!r}")
        fields: dict[str, Any] = {
            "status": status,
            "last_error": safe(last_error)[:500] if last_error else None,
            "updated_at": utcnow(),
        }
        if version is not None:
            fields["version"] = version
        if edition_year is not None:
            fields["edition_year"] = edition_year
        await self.packages.update_one(
            {"_id": package_id},
            {"$set": fields, "$setOnInsert": {"source": SOURCE}},
            upsert=True,
        )

    # ---------------------------------------------------------------- granules

    async def granule_states(self, package_id: str) -> dict[str, dict[str, Any]]:
        cursor = self.documents.find(
            {"package_id": package_id},
            {"_id": 0, "document_id": 1, "content_version": 1, "status": 1, "attempts": 1},
        )
        return {doc["document_id"]: doc async for doc in cursor}

    async def mark_granules(self, package_id: str, updates: Iterable[GranuleUpdate]) -> None:
        now = utcnow()
        operations: list[UpdateOne] = []
        for update in updates:
            fields: dict[str, Any] = {
                "content_version": update.content_version,
                "status": update.status,
                "chunk_count": update.chunk_count,
                "attempts": update.attempts,
                "failure": safe(update.failure)[:500] if update.failure else None,
                "updated_at": now,
            }
            if update.status == "completed":
                fields["completed_at"] = now
            operations.append(
                UpdateOne(
                    {"package_id": package_id, "document_id": update.granule_id},
                    {"$set": fields},
                    upsert=True,
                )
            )
        if operations:
            await self.documents.bulk_write(operations, ordered=False)

    async def forget_granules(self, package_id: str, granule_ids: Iterable[str]) -> None:
        ids = list(granule_ids)
        if ids:
            await self.documents.delete_many(
                {"package_id": package_id, "document_id": {"$in": ids}}
            )