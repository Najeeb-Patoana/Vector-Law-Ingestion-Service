from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from datetime import time
from functools import lru_cache
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from dotenv import load_dotenv

from .logsafe import REDACTOR

load_dotenv()


class ConfigError(RuntimeError):
    """Invalid or missing configuration. Messages never include secret values."""


def _get(name: str, default: str = "") -> str:
    return os.getenv(name, default).strip()


def _int(name: str, default: int, low: int, high: int) -> int:
    raw = _get(name, str(default))
    try:
        value = int(raw)
    except ValueError:
        raise ConfigError(f"{name} must be an integer") from None
    if not low <= value <= high:
        raise ConfigError(f"{name} must be between {low} and {high}")
    return value


def _url(name: str, required: bool = True) -> str:
    value = _get(name)
    if not value:
        if required:
            raise ConfigError(f"{name} is required")
        return ""
    parts = urlsplit(value)
    host = parts.hostname or ""
    local = host in ("localhost", "127.0.0.1")
    if not host or not (parts.scheme == "https" or (parts.scheme == "http" and local)):
        raise ConfigError(f"{name} must be an https:// URL")
    if "your-" in host or host.endswith("example.com"):
        raise ConfigError(f"{name} still contains a placeholder host")
    return value


def _readiness_url() -> str:
    value = _get("SCHEDULER_READINESS_URL") or _get("SCHEDULER_EMBEDDING_READINESS_URL")
    if not value:
        raise ConfigError("SCHEDULER_READINESS_URL is required")
    parts = urlsplit(value)
    host = parts.hostname or ""
    if not host or parts.scheme != "https":
        raise ConfigError("SCHEDULER_READINESS_URL must be an https:// URL")
    if "your-" in host or host.endswith("example.com"):
        raise ConfigError("SCHEDULER_READINESS_URL still contains a placeholder host")
    return value


def _parse_window(raw: str) -> tuple[time, time]:
    match = re.fullmatch(r"(\d{1,2}):(\d{2})-(\d{1,2}):(\d{2})", raw)
    if not match:
        raise ConfigError("INGEST_WINDOW must look like 15:00-01:00")
    try:
        return time(int(match[1]), int(match[2])), time(int(match[3]), int(match[4]))
    except ValueError as exc:
        raise ConfigError(f"INGEST_WINDOW is invalid: {exc}") from None


def _years(raw: str) -> frozenset[int]:
    try:
        return frozenset(int(part) for part in raw.split(",") if part.strip())
    except ValueError:
        raise ConfigError("INGEST_YEARS must be a comma-separated list of years") from None


@dataclass(frozen=True)
class Settings:
    mongodb_uri: str = field(repr=False)
    mongodb_database: str
    govinfo_api_key: str = field(repr=False)
    govinfo_base_url: str
    fetch_concurrency: int
    qdrant_cloud_url: str
    qdrant_cloud_api_key: str = field(repr=False)
    qdrant_home_url: str
    qdrant_home_api_key: str = field(repr=False)
    qdrant_collection: str
    qdrant_batch_size: int
    delete_concurrency: int
    embedding_url: str
    embedding_api_key: str = field(repr=False)
    embedding_model: str
    embedding_dim: int
    embedding_batch_size: int
    embedding_concurrency: int
    granule_window: int
    max_attempts: int
    lease_minutes: int
    zone: ZoneInfo
    window_start: time
    window_end: time
    safety_minutes: int
    readiness_urls: tuple[str, ...]
    alert_webhook_url: str = field(repr=False)
    only_years: frozenset[int]
    log_level: str


@lru_cache(maxsize=1)
def load_settings() -> Settings:
    mongodb_uri = _get("MONGODB_URI")
    govinfo_key = _get("GOVINFO_API_KEY")
    if not mongodb_uri:
        raise ConfigError("MONGODB_URI is required")
    if not govinfo_key:
        raise ConfigError("GOVINFO_API_KEY is required")

    window_start, window_end = _parse_window(_get("INGEST_WINDOW", "15:00-01:00"))
    try:
        zone = ZoneInfo(_get("INGEST_TZ", "Asia/Karachi"))
    except ZoneInfoNotFoundError:
        raise ConfigError("INGEST_TZ is not a valid IANA timezone") from None

    qdrant_cloud_key = _get("QDRANT_API_KEY")
    qdrant_home_key = _get("QDRANT_HOME_API_KEY")
    embedding_key = _get("QWEN_EMBEDDING_API_KEY")
    webhook = _url("ALERT_WEBHOOK_URL", required=False)

    # Register every credential so it is redacted from all logs and stored errors.
    REDACTOR.register(govinfo_key, qdrant_cloud_key, qdrant_home_key, embedding_key,
                      urlsplit(mongodb_uri).password, webhook)

    return Settings(
        mongodb_uri=mongodb_uri,
        mongodb_database=_get("MONGODB_DATABASE", "vector_law_ingestion"),
        govinfo_api_key=govinfo_key,
        govinfo_base_url=_get("GOVINFO_BASE_URL", "https://api.govinfo.gov"),
        fetch_concurrency=_int("GOVINFO_FETCH_CONCURRENCY", 8, 1, 32),
        qdrant_cloud_url=_url("QDRANT_URL"),
        qdrant_cloud_api_key=qdrant_cloud_key,
        qdrant_home_url=_url("QDRANT_HOME_URL"),
        qdrant_home_api_key=qdrant_home_key,
        qdrant_collection=_get("QDRANT_COLLECTION", "vector_law"),
        qdrant_batch_size=_int("QDRANT_BATCH_SIZE", 100, 1, 2000),
        delete_concurrency=_int("QDRANT_DELETE_CONCURRENCY", 8, 1, 32),
        embedding_url=_url("QWEN_EMBEDDING_URL"),
        embedding_api_key=embedding_key,
        embedding_model=_get("QWEN_EMBEDDING_MODEL", "Qwen/Qwen3-Embedding-4B"),
        embedding_dim=_int("EMBEDDING_DIM", 2560, 1, 16384),
        embedding_batch_size=_int("EMBEDDING_BATCH_SIZE", 8, 1, 256),
        embedding_concurrency=_int("EMBEDDING_CONCURRENCY", 2, 1, 8),
        granule_window=_int("GRANULE_WINDOW", 48, 1, 1000),
        max_attempts=_int("GRANULE_MAX_ATTEMPTS", 5, 1, 50),
        lease_minutes=_int("LEASE_MINUTES", 15, 5, 240),
        zone=zone,
        window_start=window_start,
        window_end=window_end,
        safety_minutes=_int("WINDOW_SAFETY_MINUTES", 10, 0, 120),
        readiness_urls=(_readiness_url(),),
        alert_webhook_url=webhook,
        only_years=_years(_get("INGEST_YEARS")),
        log_level=_get("LOG_LEVEL", "INFO").upper(),
    )