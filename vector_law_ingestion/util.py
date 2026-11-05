from __future__ import annotations

import asyncio
import logging
import random
from dataclasses import dataclass
from datetime import datetime, time, timedelta, timezone
from typing import Any, Awaitable, Callable, Iterable
from zoneinfo import ZoneInfo

from .logsafe import safe

LOGGER = logging.getLogger("vector_law_ingestion")


class FatalError(Exception):
    """Abort the run. Saved state is kept, so the next scheduled run resumes."""


class StopRun(Exception):
    """End the run early and cleanly (quota exhausted, lease taken over)."""


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def seconds_until(moment: datetime) -> float:
    return max(0.0, (moment - utcnow()).total_seconds())


def backoff(attempt: int, cap: float = 120.0) -> float:
    return min(cap, 2.0 ** attempt) * (0.5 + random.random())


async def gather_strict(awaitables: Iterable[Awaitable[Any]]) -> list[Any]:
    """Like asyncio.gather, but cancels siblings on the first failure."""
    tasks = [asyncio.ensure_future(item) for item in awaitables]
    try:
        return await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


async def bounded(semaphore: asyncio.Semaphore, awaitable: Awaitable[Any]) -> Any:
    async with semaphore:
        return await awaitable


async def retry(operation: Callable[[], Awaitable[Any]], *, attempts: int, label: str) -> Any:
    for attempt in range(1, attempts + 1):
        try:
            return await operation()
        except FatalError:
            raise
        except Exception as exc:
            if attempt == attempts:
                raise
            delay = backoff(attempt, cap=60)
            LOGGER.warning("%s failed (attempt %d/%d): %s; retrying in %.0fs",
                           label, attempt, attempts, safe(f"{type(exc).__name__}: {exc}"), delay)
            await asyncio.sleep(delay)


@dataclass(frozen=True)
class Window:
    """Daily window in a fixed zone. Supports windows that cross midnight."""

    zone: ZoneInfo
    start: time
    end: time

    def local(self, moment: datetime) -> datetime:
        return moment.astimezone(self.zone)

    def contains(self, moment: datetime) -> bool:
        current = self.local(moment).time()
        if self.start <= self.end:
            return self.start <= current < self.end
        return current >= self.start or current < self.end

    def close_at(self, moment: datetime) -> datetime:
        local = self.local(moment)
        close = datetime.combine(local.date(), self.end, tzinfo=self.zone)
        return close if close > local else close + timedelta(days=1)