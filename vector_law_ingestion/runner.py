"""Command-line entry point and run orchestration.

Exit codes
  0  completed, or stopped at the soft deadline with no failures
  1  crash, or a fatal error during the run
  2  refused: scheduled start outside the window, or too late to start
  3  another run holds the lease (benign)
  4  readiness never passed before the stop time
  5  configuration or dependency check failed, or bad arguments
  6  finished with failed or dead granules or packages
  7  lease lost during the run
  8  stopped: SIGTERM/SIGINT, GovInfo quota, or hard window close
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import inspect
import os
import signal
import sys
import uuid
from datetime import datetime, timedelta
from typing import Any

from motor.motor_asyncio import AsyncIOMotorClient

from .config import ConfigError, Settings, load_settings
from .embedding import EmbeddingClient
from .govinfo import GovInfoClient
from .logsafe import safe, setup_logging
from .observe import Progress, Reporter, print_status, use_json_logs
from .pipeline import NotReady, Pipeline, RunOptions, probe
from .state import State
from .util import LOGGER, FatalError, StopRun, Window, utcnow
from .vectorstore import VectorStores

MANUAL_MAX_HOURS = 12
MIN_START_MINUTES = 2


class Exit:
    OK = 0
    CRASH = 1
    OUTSIDE_WINDOW = 2
    LEASE_HELD = 3
    NOT_READY = 4
    CONFIG = 5
    PARTIAL = 6
    LEASE_LOST = 7
    STOPPED = 8


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:  # type: ignore[override]
        sys.stderr.write(f"argument error: {message}\n")
        raise SystemExit(Exit.CONFIG)


def _parse(argv: list[str]) -> argparse.Namespace:
    parser = _Parser(
        prog="python -m vector_law_ingestion",
        description="GovInfo US Code to Qdrant ingestion.",
    )
    parser.add_argument("--scheduled", action="store_true",
                        help="cron mode: refuse to start outside the ingestion window")
    parser.add_argument("--check", action="store_true",
                        help="verify every dependency and exit")
    parser.add_argument("--status", action="store_true",
                        help="show recent runs and exit")
    parser.add_argument("--dry-run", action="store_true",
                        help="fetch and chunk only: no embeddings, no writes, no lease")
    parser.add_argument("--years", default="",
                        help="comma-separated edition years, e.g. 2024 or 2023,2024")
    parser.add_argument("--limit-packages", type=int, default=0,
                        help="process at most N packages (canary runs)")
    args = parser.parse_args(argv)
    if args.limit_packages < 0:
        parser.error("--limit-packages must be >= 0")
    return args


class _NoJobs:
    """Stand-in for the job collection during dry runs."""

    async def update_one(self, *args: Any, **kwargs: Any) -> None:
        return None


class _Clients:
    def __init__(self) -> None:
        self.gov: Any = None
        self.emb: Any = None
        self.stores: Any = None

    async def close(self) -> None:
        for name in ("stores", "emb", "gov"):
            await _close(getattr(self, name), name)


async def _await_maybe(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


async def _close(obj: Any, name: str = "client") -> None:
    if obj is None:
        return
    try:
        await _await_maybe(obj.close())
    except Exception as exc:
        LOGGER.warning("closing %s failed: %s", name, type(exc).__name__)


async def _sleep_until(moment: datetime) -> None:
    await asyncio.sleep(max((moment - utcnow()).total_seconds(), 0.0))


def _install_signals(task: asyncio.Task) -> list[signal.Signals]:
    loop = asyncio.get_running_loop()
    installed: list[signal.Signals] = []
    for sig in (signal.SIGTERM, signal.SIGINT):
        def handler(s: signal.Signals = sig) -> None:
            LOGGER.warning(
                "%s received: cancelling in-flight work "
                "(granules in flight are retried on the next run)",
                s.name,
            )
            task.cancel()

        try:
            loop.add_signal_handler(sig, handler)
            installed.append(sig)
        except (NotImplementedError, RuntimeError):
            continue
    return installed


def _remove_signals(installed: list[signal.Signals]) -> None:
    loop = asyncio.get_running_loop()
    for sig in installed:
        with contextlib.suppress(Exception):
            loop.remove_signal_handler(sig)


def _plan_window(cfg: Settings, scheduled: bool) -> tuple[datetime, datetime] | None:
    """Return (hard close, soft stop) or None when the run must be refused."""
    now = utcnow()
    if not scheduled:
        close_at = now + timedelta(hours=MANUAL_MAX_HOURS)
        return close_at, close_at

    window = Window(cfg.zone, cfg.window_start, cfg.window_end)
    if not window.contains(now):
        LOGGER.error(
            "refusing to start: outside the ingestion window %s to %s (%s)",
            cfg.window_start, cfg.window_end, cfg.zone,
        )
        return None
    close_at = window.close_at(now)
    stop_at = close_at - timedelta(minutes=cfg.safety_minutes)
    if stop_at - now < timedelta(minutes=MIN_START_MINUTES):
        LOGGER.error(
            "refusing to start: fewer than %d minutes left in the window", MIN_START_MINUTES
        )
        return None
    return close_at, stop_at


def _years(args: argparse.Namespace, cfg: Settings) -> frozenset[str] | None:
    if args.years.strip():
        return frozenset(y.strip() for y in args.years.split(",") if y.strip())
    configured = frozenset(str(y) for y in (cfg.only_years or ()))
    return configured or None


async def _drive(
    cfg: Settings,
    opts: RunOptions,
    progress: Progress,
    state: State | None,
    lost: asyncio.Event,
    close_at: datetime,
    clients: _Clients,
) -> tuple[int, str]:
    try:
        clients.gov = GovInfoClient(
            cfg.govinfo_base_url, cfg.govinfo_api_key, cfg.fetch_concurrency
        )
        clients.emb = EmbeddingClient(
            cfg.embedding_url,
            cfg.embedding_api_key,
            cfg.embedding_model,
            cfg.embedding_dim,
            cfg.embedding_batch_size,
            cfg.embedding_concurrency,
        )
        if not opts.dry_run:
            clients.stores = await VectorStores.open(cfg)
    except Exception as exc:
        reason = safe(f"{type(exc).__name__}: {exc}")[:300]
        LOGGER.error("dependency setup failed: %s", reason)
        progress.error(reason)
        return Exit.CONFIG, "failed"

    pipeline = Pipeline(
        cfg,
        opts,
        progress,
        govinfo=clients.gov,
        embedder=clients.emb,
        stores=clients.stores,
        state=state,
    )
    task = asyncio.create_task(pipeline.run(), name="pipeline")
    lost_task = asyncio.create_task(lost.wait(), name="lease-watch")
    deadline_task = asyncio.create_task(_sleep_until(close_at), name="window-deadline")

    installed = _install_signals(task)
    try:
        await asyncio.wait(
            {task, lost_task, deadline_task}, return_when=asyncio.FIRST_COMPLETED
        )
    finally:
        _remove_signals(installed)

    if not task.done():
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task
        lost_task.cancel()
        deadline_task.cancel()
        if lost_task.done():
            LOGGER.error("lease lost during the run; stopped")
            return Exit.LEASE_LOST, "aborted"
        LOGGER.error("hard window close reached; stopped")
        return Exit.STOPPED, "aborted"

    lost_task.cancel()
    deadline_task.cancel()

    if task.cancelled():
        return Exit.STOPPED, "aborted"
    try:
        result = task.result()
    except NotReady as exc:
        reason = safe(str(exc))[:300]
        LOGGER.error("readiness never passed: %s", reason)
        progress.error(reason)
        return Exit.NOT_READY, "failed"
    except StopRun as exc:
        reason = safe(str(exc))[:300]
        LOGGER.warning("run stopped: %s", reason)
        progress.error(reason)
        return Exit.STOPPED, "aborted"

    if result.packages_failed or result.granules_bad:
        return Exit.PARTIAL, "partial"
    if result.stopped_early:
        return Exit.OK, "partial"
    return Exit.OK, "completed"


async def _execute(
    cfg: Settings,
    opts: RunOptions,
    close_at: datetime,
    *,
    state: State | None,
    lost: asyncio.Event,
    jobs: Any,
    heartbeat_url: str,
    webhook_url: str,
) -> int:
    progress = Progress(run_id=uuid.uuid4().hex[:12], window_close=close_at.isoformat())
    reporter = Reporter(progress, jobs, heartbeat_url=heartbeat_url, webhook_url=webhook_url)
    clients = _Clients()
    code, status = Exit.CRASH, "failed"
    try:
        await reporter.begin()
        code, status = await _drive(cfg, opts, progress, state, lost, close_at, clients)
    except asyncio.CancelledError:
        code, status = Exit.STOPPED, "aborted"
        raise
    except Exception as exc:
        reason = safe(f"{type(exc).__name__}: {exc}")[:300]
        LOGGER.exception("run crashed: %s", reason)
        progress.error(reason)
        code, status = Exit.CRASH, "failed"
    finally:
        await clients.close()
        await reporter.stop(status, code)
    return code


async def _run(cfg: Settings, args: argparse.Namespace) -> int:
    plan = _plan_window(cfg, args.scheduled)
    if plan is None:
        return Exit.OUTSIDE_WINDOW
    close_at, stop_at = plan
    opts = RunOptions(
        stop_at=stop_at,
        years=_years(args, cfg),
        limit_packages=args.limit_packages,
        dry_run=args.dry_run,
    )

    if args.dry_run:
        LOGGER.info("dry run: no embeddings, no writes, no lease")
        return await _execute(
            cfg,
            opts,
            close_at,
            state=None,
            lost=asyncio.Event(),
            jobs=_NoJobs(),
            heartbeat_url="",
            webhook_url="",
        )

    try:
        state = await State.connect(cfg.mongodb_uri, cfg.mongodb_database)
    except Exception as exc:
        LOGGER.error("cannot reach MongoDB: %s", safe(f"{type(exc).__name__}: {exc}")[:300])
        return Exit.CONFIG

    try:
        async with state.lease(cfg.lease_minutes) as lost:
            if lost is None:
                LOGGER.warning("another ingestion run holds the lease; exiting without work")
                return Exit.LEASE_HELD
            return await _execute(
                cfg,
                opts,
                close_at,
                state=state,
                lost=lost,
                jobs=state.jobs,
                heartbeat_url=os.getenv("HEARTBEAT_URL", "").strip(),
                webhook_url=(cfg.alert_webhook_url or "").strip(),
            )
    finally:
        state.close()


async def _check(cfg: Settings) -> int:
    failures = 0

    def report(name: str, ok: bool, detail: str) -> None:
        nonlocal failures
        if not ok:
            failures += 1
        LOGGER.info("check %-11s %s %s", name, "PASS" if ok else "FAIL", safe(detail))

    async def run_check(name: str, action: Any) -> None:
        try:
            ok, detail = await action()
        except Exception as exc:
            ok, detail = False, f"{type(exc).__name__}: {exc}"
        report(name, ok, detail)

    async def mongodb() -> tuple[bool, str]:
        client = AsyncIOMotorClient(cfg.mongodb_uri, tz_aware=True, serverSelectionTimeoutMS=10_000)
        try:
            await client.admin.command("ping")
            return True, f"database={cfg.mongodb_database}"
        finally:
            client.close()

    async def govinfo() -> tuple[bool, str]:
        gov = GovInfoClient(cfg.govinfo_base_url, cfg.govinfo_api_key, cfg.fetch_concurrency)
        try:
            result = await _await_maybe(gov.ping())
            return result is not False, "api reachable"
        finally:
            await _close(gov, "govinfo")

    async def qdrant() -> tuple[bool, str]:
        stores = await VectorStores.open(cfg)
        try:
            return True, f"collection={cfg.qdrant_collection} dim={cfg.embedding_dim}"
        finally:
            await _close(stores, "qdrant")

    async def embedding() -> tuple[bool, str]:
        emb = EmbeddingClient(
            cfg.embedding_url,
            cfg.embedding_api_key,
            cfg.embedding_model,
            cfg.embedding_dim,
            cfg.embedding_batch_size,
            cfg.embedding_concurrency,
        )
        try:
            vectors = await emb.embed(["health check"])
            vector = vectors[0] if vectors else None
            ok = vector is not None and len(vector) == cfg.embedding_dim
            size = len(vector) if vector is not None else None
            return ok, f"dimension={size} expected={cfg.embedding_dim}"
        finally:
            await _close(emb, "embedding")

    async def readiness() -> tuple[bool, str]:
        problems = await probe(cfg.readiness_urls)
        return not problems, "; ".join(problems) or "all dependencies healthy"

    await run_check("mongodb", mongodb)
    await run_check("govinfo", govinfo)
    await run_check("qdrant", qdrant)
    await run_check("embedding", embedding)
    await run_check("readiness", readiness)

    if failures:
        LOGGER.error("%d check(s) failed", failures)
        return Exit.CONFIG
    LOGGER.info("all checks passed")
    return Exit.OK


def main(argv: list[str] | None = None) -> int:
    args = _parse(sys.argv[1:] if argv is None else argv)
    setup_logging(os.getenv("LOG_LEVEL", "INFO").strip().upper())
    use_json_logs(os.getenv("LOG_FORMAT", "text").strip().lower() == "json")

    try:
        cfg = load_settings()
    except ConfigError as exc:
        LOGGER.error("configuration error: %s", safe(str(exc)))
        return Exit.CONFIG

    try:
        if args.status:
            return asyncio.run(print_status(cfg.mongodb_uri, cfg.mongodb_database))
        if args.check:
            return asyncio.run(_check(cfg))
        return asyncio.run(_run(cfg, args))
    except KeyboardInterrupt:
        return Exit.STOPPED