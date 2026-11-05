"""Run observability: JSON logs, progress, heartbeats, notifications, status.

This module reports on a run. It never decides whether data is correct.
Every string it emits passes through logsafe.safe().
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, TextIO
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import httpx
from motor.motor_asyncio import AsyncIOMotorClient

from .logsafe import REDACTOR, safe
from .util import LOGGER

JOBS_COLLECTION = "ingestion_jobs"
REPORT_SECONDS = 60.0
STALE_AFTER_SECONDS = 300.0
KARACHI = ZoneInfo("Asia/Karachi")
VALID_OUTCOMES = frozenset({"ingested", "skipped", "failed"})


def _now() -> datetime:
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------- JSON logs

class JsonFormatter(logging.Formatter):
    """One JSON object per line. Extra fields come from record.fields."""

    def format(self, record: logging.LogRecord) -> str:
        entry: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="seconds"),
            "level": record.levelname,
            "logger": record.name,
            "msg": safe(record.getMessage()),
        }
        if record.exc_info:
            entry["exc"] = safe(self.formatException(record.exc_info))
        fields = getattr(record, "fields", None)
        if isinstance(fields, dict):
            entry["fields"] = fields
        return json.dumps(entry, default=str, ensure_ascii=False)


def use_json_logs(enabled: bool) -> None:
    """Swap the formatter on existing handlers. The redacting filter stays in place."""
    if not enabled:
        return
    for handler in {*logging.getLogger().handlers, *LOGGER.handlers}:
        handler.setFormatter(JsonFormatter())


# ----------------------------------------------------------------- progress

@dataclass
class Progress:
    run_id: str
    window_close: str = ""
    phase: str = "starting"
    year: str = ""
    package_id: str = ""
    packages_total: int = 0
    packages_done: int = 0
    packages_skipped: int = 0
    packages_failed: int = 0
    granules_total: int = 0
    granules_done: int = 0
    granules_failed: int = 0
    granules_dead: int = 0
    chunks_written: int = 0
    errors: list[str] = field(default_factory=list)
    started_mono: float = field(default_factory=time.monotonic)
    started_at: datetime = field(default_factory=_now)

    def elapsed(self) -> float:
        return time.monotonic() - self.started_mono

    def finished(self) -> int:
        return self.packages_done + self.packages_skipped + self.packages_failed

    def percent(self) -> float:
        if self.packages_total == 0:
            return 0.0
        return 100.0 * self.finished() / self.packages_total

    def set_phase(self, phase: str, *, year: str | None = None, package_id: str | None = None) -> None:
        """None leaves a field unchanged. An empty string clears it."""
        self.phase = phase
        if year is not None:
            self.year = year
        if package_id is not None:
            self.package_id = package_id

    def plan_packages(self, total: int) -> None:
        self.packages_total = total

    def package_done(self, package_id: str, outcome: str) -> None:
        if outcome not in VALID_OUTCOMES:
            raise ValueError(f"unknown package outcome: {outcome}")
        if outcome == "ingested":
            self.packages_done += 1
        elif outcome == "skipped":
            self.packages_skipped += 1
        else:
            self.packages_failed += 1
        self.package_id = ""

    def plan_granules(self, pending: int) -> None:
        self.granules_total += pending

    def window_done(self, *, completed: int, failed: int, dead: int, chunks: int) -> None:
        self.granules_done += completed
        self.granules_failed += failed
        self.granules_dead += dead
        self.chunks_written += chunks

    def error(self, message: str) -> None:
        self.errors.append(safe(message)[:500])
        del self.errors[:-20]

    def line(self) -> str:
        per_min = self.granules_done / max(self.elapsed() / 60.0, 1.0)
        remaining = max(self.granules_total - self.granules_done - self.granules_dead, 0)
        if remaining == 0:
            eta = "none left"
        elif per_min > 0:
            eta = f"~{remaining / per_min:.0f} min"
        else:
            eta = "unknown"
        return (
            f"run={self.run_id} phase={self.phase} year={self.year or '-'} "
            f"pkg={self.package_id or '-'} | packages {self.finished()}/{self.packages_total} "
            f"({self.percent():.0f}%) ingested={self.packages_done} skipped={self.packages_skipped} "
            f"failed={self.packages_failed} | granules done={self.granules_done} "
            f"failed={self.granules_failed} dead={self.granules_dead} remaining={remaining} | "
            f"chunks={self.chunks_written} | {per_min:.1f} granules/min eta {eta}"
        )

    def snapshot(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "phase": self.phase,
            "year": self.year,
            "package_id": self.package_id,
            "window_close": self.window_close,
            "packages_total": self.packages_total,
            "packages_done": self.packages_done,
            "packages_skipped": self.packages_skipped,
            "packages_failed": self.packages_failed,
            "granules_total": self.granules_total,
            "granules_done": self.granules_done,
            "granules_failed": self.granules_failed,
            "granules_dead": self.granules_dead,
            "chunks_written": self.chunks_written,
            "percent": round(self.percent(), 1),
            "elapsed_seconds": round(self.elapsed()),
            "errors": list(self.errors),
        }


# ---------------------------------------------------------- notifications

async def notify(url: str, title: str, body: str) -> None:
    """Send a Discord or Slack-compatible message. Never raises."""
    if not url:
        return
    text = safe(f"**{title}**\n{body}")[:1900]
    host = urlsplit(url).hostname or ""
    payload = {"content": text} if "discord" in host else {"text": text}
    try:
        async with httpx.AsyncClient(timeout=10, follow_redirects=False) as client:
            response = await client.post(url, json=payload)
            response.raise_for_status()
    except Exception as exc:  # alerting must never break the run
        LOGGER.warning("alert webhook failed: %s", safe(repr(exc)))


# ---------------------------------------------------------------- reporter

class Reporter:
    """Periodic progress lines, job-record upserts, heartbeat pings, and the final summary."""

    def __init__(
        self,
        progress: Progress,
        jobs: Any,
        *,
        heartbeat_url: str = "",
        webhook_url: str = "",
        every: float = REPORT_SECONDS,
    ) -> None:
        self.progress = progress
        self.jobs = jobs
        self.heartbeat_url = heartbeat_url
        self.webhook_url = webhook_url
        self.every = every
        self._task: asyncio.Task | None = None
        for secret in (heartbeat_url, webhook_url):
            if secret:
                REDACTOR.register(secret)

    async def begin(self) -> None:
        LOGGER.info("run started: %s", self.progress.line(), extra={"fields": self.progress.snapshot()})
        await self._save("running")
        await self._ping("/start")
        self._task = asyncio.create_task(self._loop(), name="progress-reporter")

    async def tick(self) -> None:
        LOGGER.info(self.progress.line(), extra={"fields": self.progress.snapshot()})
        await self._save("running")
        await self._ping("")

    async def stop(self, status: str, exit_code: int) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        self.progress.set_phase(status)
        LOGGER.info("run finished: %s", self.progress.line(), extra={"fields": self.progress.snapshot()})
        await self._save(status, {"finished_at": _now(), "exit_code": exit_code})
        await self._ping("/fail" if status in ("failed", "aborted") else "")
        await notify(
            self.webhook_url,
            f"[{status}] GovInfo ingestion {self.progress.run_id} (exit {exit_code})",
            self._summary(),
        )

    async def _loop(self) -> None:
        while True:
            await asyncio.sleep(self.every)
            await self.tick()

    def _summary(self) -> str:
        p = self.progress
        text = (
            f"packages {p.finished()}/{p.packages_total} "
            f"(ingested {p.packages_done}, skipped {p.packages_skipped}, failed {p.packages_failed})\n"
            f"granules done {p.granules_done}, failed {p.granules_failed}, dead {p.granules_dead}\n"
            f"chunks written {p.chunks_written}, elapsed {p.elapsed() / 60:.1f} min"
        )
        if p.errors:
            text += f"\nlast error: {p.errors[-1]}"
        return text

    async def _save(self, status: str, extra: dict[str, Any] | None = None) -> None:
        doc: dict[str, Any] = {"status": status, "heartbeat_at": _now(), **self.progress.snapshot()}
        if extra:
            doc.update(extra)
        try:
            await self.jobs.update_one(
                {"_id": self.progress.run_id},
                {"$set": doc, "$setOnInsert": {"started_at": self.progress.started_at}},
                upsert=True,
            )
        except Exception as exc:
            LOGGER.warning("could not write job record: %s", safe(repr(exc)))

    async def _ping(self, suffix: str) -> None:
        if not self.heartbeat_url:
            return
        try:
            async with httpx.AsyncClient(timeout=10, follow_redirects=False) as client:
                response = await client.get(self.heartbeat_url + suffix)
                response.raise_for_status()
        except Exception as exc:
            LOGGER.warning("heartbeat ping failed: %s", safe(repr(exc)))


# ------------------------------------------------------------------ status

def effective_status(doc: dict[str, Any], now: datetime) -> str:
    """A run marked 'running' with no recent heartbeat is reported as 'stale'."""
    status = str(doc.get("status", "unknown"))
    if status == "running":
        heartbeat = doc.get("heartbeat_at")
        if heartbeat is None or (now - heartbeat).total_seconds() > STALE_AFTER_SECONDS:
            return "stale"
    return status


def _pkt(moment: datetime | None) -> str:
    if moment is None:
        return "-"
    return moment.astimezone(KARACHI).strftime("%Y-%m-%d %H:%M")


async def print_status(uri: str, database: str, out: TextIO = sys.stdout) -> int:
    """Print the last five runs. Exit 0 if the latest run is healthy, 1 otherwise."""
    client = AsyncIOMotorClient(uri, tz_aware=True, serverSelectionTimeoutMS=10_000)
    try:
        docs = await client[database][JOBS_COLLECTION].find({}).sort("started_at", -1).to_list(length=5)
    except Exception as exc:
        out.write(f"cannot read job history: {safe(repr(exc))}\n")
        return 1
    finally:
        client.close()

    if not docs:
        out.write("no runs recorded yet\n")
        return 0

    now = _now()
    for doc in docs:
        heartbeat = doc.get("heartbeat_at")
        age = f"{(now - heartbeat).total_seconds():.0f}s ago" if heartbeat else "never"
        finished = doc.get("packages_done", 0) + doc.get("packages_skipped", 0) + doc.get("packages_failed", 0)
        out.write(
            f"{doc.get('_id')}  {effective_status(doc, now):<10} "
            f"started {_pkt(doc.get('started_at'))} PKT  last heartbeat {age}\n"
            f"    packages {finished}/{doc.get('packages_total', 0)}  "
            f"granules done {doc.get('granules_done', 0)} failed {doc.get('granules_failed', 0)} "
            f"dead {doc.get('granules_dead', 0)}  chunks {doc.get('chunks_written', 0)}\n"
        )
        errors = doc.get("errors") or []
        if errors:
            out.write(f"    last error: {errors[-1]}\n")

    latest = effective_status(docs[0], now)
    return 0 if latest in ("running", "completed", "partial") else 1