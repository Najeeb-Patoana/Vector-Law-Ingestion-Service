"""Ingestion pipeline: packages -> granules -> windows -> vectors and state.

Rules this module enforces
- Packages are processed newest edition year first, then by packageId.
- A package with a completed record and an unchanged version is skipped without
  listing its granules.
- A granule is marked completed only after both Qdrant targets accepted its points
  and its stale tail was deleted.
- A granule that fails to fetch or embed is marked failed; after GRANULE_MAX_ATTEMPTS
  it is marked dead and skipped until its content changes.
- A vector store error is fatal to the run. No granule is charged an attempt for it.
- Stale granules are purged only after a complete listing.
- Readiness is checked before every window; the run waits until the stop time.
"""

from __future__ import annotations

import asyncio
import json
from .prune import prune_granule   # or: from vector_law_ingestion.prune import prune_granule

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import httpx

from .config import Settings
from .embedding import EmbeddingClient
from .govinfo import GovInfoClient
from .logsafe import safe
from .observe import Progress
from .state import SOURCE, GranuleUpdate, State
from .textproc import (
    chunk_text,
    citation,
    clean_html,
    content_version,
    package_version,
    point_id,
)
from .util import LOGGER, FatalError, StopRun, utcnow
from .vectorstore import VectorStores

DOC_TYPE = "Federal Statute (US Code)"
SETTLED = frozenset({"completed", "dead"})
READY_NAMES = ("scheduler", "embedding", "qdrant")
READY_POLL_SECONDS = 30.0


class NotReady(StopRun):
    """Dependencies did not report healthy before the stop time."""


@dataclass(frozen=True)
class RunOptions:
    stop_at: datetime
    years: frozenset[str] | None = None
    limit_packages: int = 0
    dry_run: bool = False


@dataclass
class RunResult:
    stopped_early: bool = False
    packages_failed: int = 0
    granules_bad: int = 0


@dataclass
class _Item:
    granule: dict[str, Any]
    gid: str
    cv: str
    prev: dict[str, Any] | None
    title: str = ""
    citation: str = ""
    chunks: list[str] = field(default_factory=list)
    vectors: list[Any] | None = None
    failure: str | None = None


# ----------------------------------------------------------------- helpers

def reason_of(exc: BaseException) -> str:
    return safe(f"{type(exc).__name__}: {exc}")[:300]


def year_of(pkg: dict[str, Any]) -> str:
    edition = str(pkg.get("editionYear") or "").strip()
    if edition.isdigit():
        return edition
    parts = str(pkg.get("packageId") or "").split("-")
    if len(parts) > 1 and parts[1].isdigit():
        return parts[1]
    return ""


def year_as_int(year: str) -> int | None:
    return int(year) if year.isdigit() else None


def select_packages(
    packages: list[dict[str, Any]],
    years: frozenset[str] | None,
    limit: int,
) -> list[tuple[str, dict[str, Any]]]:
    """Filter by year, de-duplicate, sort newest year first, then by packageId."""
    rows: list[tuple[str, dict[str, Any]]] = []
    seen: set[str] = set()
    for pkg in packages:
        pid = str(pkg.get("packageId") or "")
        if not pid or pid in seen:
            continue
        seen.add(pid)
        year = year_of(pkg)
        if years and year not in years:
            continue
        rows.append((year, pkg))
    rows.sort(key=lambda row: (-int(row[0]) if row[0] else 0, str(row[1]["packageId"])))
    return rows[:limit] if limit else rows


def health_problem(status_code: int, body: str) -> str | None:
    """None when the response means healthy: HTTP 2xx and body status == 'healthy'."""
    if not 200 <= status_code < 300:
        return f"http {status_code}"
    try:
        data = json.loads(body)
    except ValueError:
        return "body is not JSON"
    if not isinstance(data, dict):
        return "body is not an object"
    status = data.get("status")
    if status != "healthy":
        return f"status={status!r}"[:80]
    return None


async def _probe_one(client: httpx.AsyncClient, url: str) -> str | None:
    response = await client.get(url)
    return health_problem(response.status_code, response.text)


async def probe(urls: tuple[str, ...]) -> list[str]:
    """Return one problem string per failing dependency. URLs are never included."""
    async with httpx.AsyncClient(
        timeout=15.0,
        follow_redirects=False,
        headers={"ngrok-skip-browser-warning": "1"},
    ) as client:
        results = await asyncio.gather(
            *(_probe_one(client, url) for url in urls), return_exceptions=True
        )
    problems: list[str] = []
    for index, result in enumerate(results):
        name = READY_NAMES[index] if index < len(READY_NAMES) else f"check{index}"
        if isinstance(result, BaseException):
            problems.append(f"{name}: unreachable ({type(result).__name__})")
        elif result:
            problems.append(f"{name}: {result}")
    return problems


async def _gather_strict(coros: list[Any]) -> list[Any]:
    """Run coroutines concurrently. The first failure cancels the siblings and re-raises."""
    tasks = [asyncio.ensure_future(coro) for coro in coros]
    try:
        return await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


# ----------------------------------------------------------------- pipeline

class Pipeline:
    def __init__(
        self,
        cfg: Settings,
        opts: RunOptions,
        progress: Progress,
        *,
        govinfo: GovInfoClient,
        embedder: EmbeddingClient,
        stores: VectorStores | None,
        state: State | None,
    ) -> None:
        self.cfg = cfg
        self.opts = opts
        self.progress = progress
        self.govinfo = govinfo
        self.embedder = embedder
        self.stores = stores
        self.state = state
        self._delete_slots = asyncio.Semaphore(cfg.delete_concurrency)

    # ----------------------------------------------------------- control

    def _past_stop(self) -> bool:
        return utcnow() >= self.opts.stop_at

    async def _ensure_ready(self) -> None:
        if self.opts.dry_run:
            return
        while True:
            problems = await probe(self.cfg.readiness_urls)
            if not problems:
                return
            self.progress.set_phase("waiting")
            summary = "; ".join(problems)
            LOGGER.warning("waiting for dependencies: %s", summary)
            remaining = (self.opts.stop_at - utcnow()).total_seconds()
            if remaining <= 0:
                raise NotReady(f"dependencies not ready before the stop time: {summary}")
            await asyncio.sleep(min(READY_POLL_SECONDS, remaining))

    async def run(self) -> RunResult:
        result = RunResult()
        self.progress.set_phase("listing")
        packages = await self.govinfo.packages()
        selected = select_packages(packages, self.opts.years, self.opts.limit_packages)
        self.progress.plan_packages(len(selected))
        LOGGER.info(
            "run plan: %d package(s), years=%s, dry_run=%s",
            len(selected),
            sorted(self.opts.years) if self.opts.years else "all",
            self.opts.dry_run,
        )

        for year, pkg in selected:
            if self._past_stop():
                result.stopped_early = True
                break
            pid = str(pkg["packageId"])
            self.progress.set_phase("package", year=year, package_id=pid)
            try:
                outcome = await self._package(pkg, year, result)
            except (FatalError, StopRun):
                raise
            except Exception as exc:
                reason = reason_of(exc)
                LOGGER.error("package %s failed, continuing: %s", pid, reason)
                self.progress.error(f"{pid}: {reason}")
                if self.state is not None:
                    await self.state.set_package(
                        pid,
                        status="failed",
                        last_error=reason,
                        edition_year=year_as_int(year),
                    )
                outcome = "failed"

            if outcome == "stopped":
                result.stopped_early = True
                break
            if outcome == "failed":
                result.packages_failed += 1
            self.progress.package_done(pid, outcome)

        self.progress.set_phase("finishing")
        return result

    # ----------------------------------------------------------- packages

    async def _package(self, pkg: dict[str, Any], year: str, result: RunResult) -> str:
        pid = str(pkg["packageId"])
        year_int = year_as_int(year)
        version = package_version(pkg)

        if self.state is not None:
            stored = await self.state.package_state(pid)
            if stored and stored.get("status") == "completed" and stored.get("version") == version:
                return "skipped"

        granules = [g for g in await self.govinfo.granules(pid) if g.get("granuleId")]
        known = await self.state.granule_states(pid) if self.state is not None else {}

        statuses: dict[str, str] = {}
        pending: list[dict[str, Any]] = []
        for granule in granules:
            gid = str(granule["granuleId"])
            prior = known.get(gid)
            if (
                prior
                and prior.get("content_version") == content_version(granule)
                and prior.get("status") in SETTLED
            ):
                statuses[gid] = str(prior["status"])
            else:
                pending.append(granule)

        self.progress.plan_granules(len(pending))
        LOGGER.info("package %s: %d granule(s), %d pending", pid, len(granules), len(pending))

        size = self.cfg.granule_window
        for start in range(0, len(pending), size):
            if self._past_stop():
                return "stopped"
            await self._ensure_ready()
            batch = pending[start:start + size]
            updates = await self._window(pid, year_int, batch, known)
            for update in updates:
                statuses[update.granule_id] = update.status
            self._report_window(updates, result)

        # Only reached when the listing completed, so stale detection is safe.
        if self.state is not None:
            current = {str(g["granuleId"]) for g in granules}
            stale = [gid for gid in known if gid not in current]
            if stale:
                LOGGER.info("package %s: purging %d granule(s) no longer listed", pid, len(stale))
                await _gather_strict([self._purge(pid, gid, None) for gid in stale])
                await self.state.forget_granules(pid, stale)

        bad = sorted(gid for gid, status in statuses.items() if status in ("failed", "dead"))
        if self.state is not None:
            if bad:
                await self.state.set_package(
                    pid,
                    status="partial",
                    version=version,
                    edition_year=year_int,
                    last_error=f"{len(bad)} granule(s) failed or dead",
                )
            else:
                await self.state.set_package(
                    pid, status="completed", version=version, edition_year=year_int
                )

        if bad:
            return "failed"
        return "ingested" if pending else "skipped"

    # ------------------------------------------------------------ windows

    async def _window(
        self,
        pid: str,
        year_int: int | None,
        batch: list[dict[str, Any]],
        known: dict[str, dict[str, Any]],
    ) -> list[GranuleUpdate]:
        self.progress.set_phase("fetching")
        items = await _gather_strict(
            [self._fetch_item(pid, granule, known) for granule in batch]
        )

        if self.opts.dry_run:
            for item in items:
                if item.failure:
                    LOGGER.warning("[dry-run] %s %s failed: %s", pid, item.gid, item.failure)
                else:
                    LOGGER.info("[dry-run] %s %s chunks=%d", pid, item.gid, len(item.chunks))
            return [self._update(item) for item in items]

        self.progress.set_phase("embedding")
        await self._embed(items)

        self.progress.set_phase("writing")
        ok_items = [item for item in items if item.failure is None]
        points = [point for item in ok_items for point in self._points(pid, year_int, item)]
        size = self.cfg.qdrant_batch_size
        for start in range(0, len(points), size):
            await self.stores.upsert(points[start:start + size])

        # Remove stale tails. A zero-chunk granule deletes everything it had.
        await _gather_strict(
            [self._purge(pid, item.gid, len(item.chunks)) for item in ok_items]
        )

        updates = [self._update(item) for item in items]
        await self.state.mark_granules(pid, updates)
        LOGGER.info(
            "window %s: %d granule(s), %d chunk(s) written",
            pid,
            len(updates),
            sum(len(item.chunks) for item in ok_items),
        )
        return updates

    async def _fetch_item(
        self,
        pid: str,
        granule: dict[str, Any],
        known: dict[str, dict[str, Any]],
    ) -> _Item:
        gid = str(granule["granuleId"])
        item = _Item(granule=granule, gid=gid, cv=content_version(granule), prev=known.get(gid))
        try:
            raw = await self.govinfo.html(pid, gid)
            title = " ".join(str(granule.get("title") or "").split())
            body = clean_html(raw)
            full = body if (not title or body.startswith(title)) else f"{title}\n\n{body}"
            item.title = title
            item.citation = citation(raw, gid)
            item.chunks = chunk_text(full) if full.strip() else []
        except (FatalError, StopRun):
            raise
        except Exception as exc:
            item.failure = reason_of(exc)
        return item

    async def _embed(self, items: list[_Item]) -> None:
        pending = [item for item in items if item.failure is None and item.chunks]
        texts = [chunk for item in pending for chunk in item.chunks]
        vectors = await self.embedder.embed(texts) if texts else []
        if len(vectors) != len(texts):
            raise FatalError(f"embedder returned {len(vectors)} vectors for {len(texts)} texts")

        cursor = 0
        for item in pending:
            count = len(item.chunks)
            item.vectors = list(vectors[cursor:cursor + count])
            cursor += count
            missing = sum(1 for vector in item.vectors if vector is None)
            if missing:
                item.failure = f"embedding failed for {missing} of {count} chunk(s)"
                item.vectors = None

        for item in items:
            if item.failure is None and item.vectors is None:
                item.vectors = []

    def _points(self, pid: str, year: int | None, item: _Item) -> list[dict[str, Any]]:
        total = len(item.chunks)
        return [
            {
                "id": point_id(item.gid, index),
                "vector": vector,
                "payload": {
                    "documentType": DOC_TYPE,
                    "citation": item.citation,
                    "heading": item.title,
                    "packageId": pid,
                    "granuleId": item.gid,
                    "year": year,
                    "totalChunks": total,
                    "source": SOURCE,
                    "chunkIndex": index,
                    "text": chunk,
                },
            }
            for index, (chunk, vector) in enumerate(zip(item.chunks, item.vectors or []))
        ]

    def _update(self, item: _Item) -> GranuleUpdate:
        if item.failure is None:
            return GranuleUpdate(
                item.gid,
                item.cv,
                "completed",
                chunk_count=len(item.chunks),
                attempts=0,
                failure=None,
            )
        prior = 0
        if item.prev and item.prev.get("content_version") == item.cv:
            prior = int(item.prev.get("attempts") or 0)
        attempts = prior + 1
        status = "dead" if attempts >= self.cfg.max_attempts else "failed"
        return GranuleUpdate(
            item.gid,
            item.cv,
            status,
            chunk_count=0,
            attempts=attempts,
            failure=item.failure,
        )

    def _report_window(self, updates: list[GranuleUpdate], result: RunResult) -> None:
        completed = [update for update in updates if update.status == "completed"]
        failed = sum(1 for update in updates if update.status == "failed")
        dead = sum(1 for update in updates if update.status == "dead")
        self.progress.window_done(
            completed=len(completed),
            failed=failed,
            dead=dead,
            chunks=sum(update.chunk_count for update in completed),
        )
        result.granules_bad += failed + dead

    async def _purge(self, package_id: str, granule_id: str, gte: int | None) -> None:
        async with self._delete_slots:
            await self.stores.delete(package_id, granule_id, gte)