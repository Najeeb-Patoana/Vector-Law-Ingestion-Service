from __future__ import annotations

import asyncio
from urllib.parse import parse_qsl, quote, urlencode, urljoin, urlsplit, urlunsplit

import httpx

from .util import FatalError, StopRun, backoff

MAX_ATTEMPTS = 5
PAGE_CAP = 1000


class GovInfoError(Exception):
    """A request failed in a way that may succeed later."""


class GovInfoFatal(FatalError):
    """The API key was rejected. Nothing works until it is fixed."""


class GovInfoRateLimited(StopRun):
    """The API quota is exhausted. Resume in a later run."""


def _retry_after(response: httpx.Response) -> float:
    try:
        return max(0.0, float(response.headers.get("Retry-After", "0")))
    except ValueError:
        return 0.0


class GovInfoClient:
    def __init__(self, base_url: str, api_key: str, concurrency: int) -> None:
        self._base = base_url.rstrip("/")
        self._key = api_key
        self._sem = asyncio.Semaphore(concurrency)
        self._http = httpx.AsyncClient(
            timeout=httpx.Timeout(90.0, connect=15.0),
            follow_redirects=False,  # never forward the key to another host
        )

    async def close(self) -> None:
        await self._http.aclose()

    def _url(self, path: str, params: dict[str, str]) -> str:
        query = urlencode({**params, "api_key": self._key})
        return f"{self._base}/{path.lstrip('/')}?{query}"

    def _next(self, link: str) -> str:
        parts = urlsplit(urljoin(self._base + "/", link))
        query = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if k != "api_key"]
        query.append(("api_key", self._key))
        return urlunsplit(parts._replace(query=urlencode(query)))

    async def _get(self, url: str, *, as_text: bool):
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                async with self._sem:
                    response = await self._http.get(url)
            except httpx.TransportError as exc:
                if attempt == MAX_ATTEMPTS:
                    raise GovInfoError(f"network error: {type(exc).__name__}") from None
                await asyncio.sleep(backoff(attempt))
                continue

            status = response.status_code
            if status == 200:
                if as_text:
                    return response.text
                try:
                    data = response.json()
                except ValueError:
                    raise GovInfoError("GovInfo returned invalid JSON") from None
                if not isinstance(data, dict):
                    raise GovInfoError("GovInfo returned an unexpected payload")
                return data
            if status in (401, 403):
                raise GovInfoFatal(f"GovInfo rejected the API key (HTTP {status})")
            if status == 429:
                wait = _retry_after(response)
                if wait > 300 or response.headers.get("X-RateLimit-Remaining") == "0":
                    raise GovInfoRateLimited("GovInfo quota exhausted; resuming in a later run")
                if attempt == MAX_ATTEMPTS:
                    raise GovInfoRateLimited("GovInfo still rate limiting after retries")
                await asyncio.sleep(wait or backoff(attempt))
                continue
            if status >= 500 and attempt < MAX_ATTEMPTS:
                await asyncio.sleep(backoff(attempt))
                continue
            raise GovInfoError(f"HTTP {status}")
        raise GovInfoError("retries exhausted")

    async def _paginate(self, url: str, key: str) -> list[dict]:
        items: list[dict] = []
        seen: set[str] = set()
        for _ in range(PAGE_CAP):
            data = await self._get(url, as_text=False)
            items.extend(data.get(key, []))
            link = data.get("nextPage")
            if not link:
                return items
            url = self._next(link)
            if url in seen:
                raise GovInfoError(f"{key} pagination repeated a page")
            seen.add(url)
        raise GovInfoError(f"{key} pagination exceeded {PAGE_CAP} pages")

    async def ping(self) -> None:
        await self._get(self._url("collections/USCODE/1994-01-01T00:00:00Z",
                                  {"offsetMark": "*", "pageSize": "1"}), as_text=False)

    async def packages(self) -> list[dict]:
        items = await self._paginate(
            self._url("collections/USCODE/1994-01-01T00:00:00Z", {"offsetMark": "*", "pageSize": "1000"}),
            "packages")
        return list({item["packageId"]: item for item in items if item.get("packageId")}.values())

    async def granules(self, package_id: str) -> list[dict]:
        items = await self._paginate(
            self._url(f"packages/{package_id}/granules", {"offsetMark": "*", "pageSize": "100"}),
            "granules")
        return [item for item in items if item.get("granuleClass") == "LEAF" and item.get("granuleId")]

    async def html(self, package_id: str, granule_id: str) -> str:
        path = f"packages/{package_id}/granules/{quote(granule_id, safe='')}/htm"
        return await self._get(self._url(path, {}), as_text=True)