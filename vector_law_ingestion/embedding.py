from __future__ import annotations

import asyncio
import math

import httpx

from .logsafe import safe
from .util import FatalError, LOGGER, backoff, gather_strict

MAX_CALL_ATTEMPTS = 3
BREAKER_LIMIT = 25  # consecutive single-chunk failures before we assume the service is down


class EmbeddingError(Exception):
    """A batch failed. The caller may split it and retry smaller pieces."""


class EmbeddingFatal(FatalError):
    """The embedding service is unusable or misconfigured. Stop the run."""


class EmbeddingClient:
    def __init__(self, url: str, api_key: str, model: str, dim: int, batch_size: int, concurrency: int) -> None:
        self._url = url
        self._model = model
        self._dim = dim
        self._batch = batch_size
        self._sem = asyncio.Semaphore(concurrency)
        self._headers = {"Content-Type": "application/json", "ngrok-skip-browser-warning": "1"}
        if api_key:
            self._headers["Authorization"] = f"Bearer {api_key}"
        self._http = httpx.AsyncClient(timeout=httpx.Timeout(300.0, connect=15.0), follow_redirects=False)
        self._consecutive_failures = 0

    async def close(self) -> None:
        await self._http.aclose()

    async def embed(self, texts: list[str]) -> list[list[float] | None]:
        """Returns one vector per text. None marks a text that could not be embedded."""
        if not texts:
            return []
        batches = [texts[i:i + self._batch] for i in range(0, len(texts), self._batch)]
        results = await gather_strict(self._resilient(batch) for batch in batches)
        return [vector for batch in results for vector in batch]

    async def _resilient(self, texts: list[str]) -> list[list[float] | None]:
        try:
            vectors = await self._call(texts)
        except EmbeddingError as exc:
            if len(texts) > 1:
                middle = len(texts) // 2
                LOGGER.warning("embedding batch of %d failed (%s); splitting", len(texts), safe(exc))
                left = await self._resilient(texts[:middle])
                right = await self._resilient(texts[middle:])
                return left + right
            self._consecutive_failures += 1
            if self._consecutive_failures >= BREAKER_LIMIT:
                raise EmbeddingFatal(f"embedding service failed {BREAKER_LIMIT} times in a row")
            LOGGER.error("embedding failed for a single chunk (%s); its granule will be retried", safe(exc))
            return [None]
        self._consecutive_failures = 0
        return vectors

    async def _call(self, texts: list[str]) -> list[list[float]]:
        body = {"model": self._model, "input": texts, "encoding_format": "float", "input_type": "document"}
        reason = "unknown"
        for attempt in range(1, MAX_CALL_ATTEMPTS + 1):
            try:
                async with self._sem:
                    response = await self._http.post(self._url, headers=self._headers, json=body)
            except httpx.TransportError as exc:
                reason = f"network {type(exc).__name__}"
            else:
                if response.status_code == 200:
                    try:
                        return self._parse(response.json(), len(texts))
                    except (ValueError, KeyError, TypeError) as exc:
                        reason = f"bad response ({type(exc).__name__})"
                elif response.status_code in (401, 403):
                    raise EmbeddingFatal(f"embedding service rejected credentials (HTTP {response.status_code})")
                elif response.status_code == 429 or response.status_code >= 500:
                    reason = f"HTTP {response.status_code}"
                else:
                    raise EmbeddingError(f"HTTP {response.status_code}")
            if attempt < MAX_CALL_ATTEMPTS:
                await asyncio.sleep(backoff(attempt, cap=30))
        raise EmbeddingError(reason)

    def _parse(self, payload: dict, expected: int) -> list[list[float]]:
        items = sorted(payload["data"], key=lambda item: item["index"])
        vectors = [item["embedding"] for item in items]
        if len(vectors) != expected:
            raise ValueError("vector count mismatch")
        for vector in vectors:
            if len(vector) != self._dim:
                raise EmbeddingFatal(f"model returned {len(vector)}-dim vectors; EMBEDDING_DIM is {self._dim}")
            if not all(math.isfinite(value) for value in vector):
                raise ValueError("non-finite values in vector")
        return vectors