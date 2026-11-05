import argparse
import asyncio
import re

from .config import ConfigError, load_settings
from .govinfo import GovInfoClient
from .state import State
from .textproc import package_version

PACKAGE_ID = re.compile(r"^USCODE-(\d{4})-title\d+$")
DEFAULT_PACKAGE_IDS = ("USCODE-2024-title1", "USCODE-2024-title10")


def parse_package_ids(package_ids: list[str]) -> list[tuple[str, int]]:
    packages = []
    for package_id in package_ids:
        match = PACKAGE_ID.fullmatch(package_id)
        if not match:
            raise RuntimeError(f"Invalid USCODE package ID: {package_id}")
        packages.append((package_id, int(match.group(1))))
    return list(dict.fromkeys(packages))


async def seed(package_ids: list[str], dry_run: bool) -> int:
    packages = parse_package_ids(package_ids)
    if dry_run:
        for package_id, year in packages:
            print(f"{package_id}\tyear={year}")
        return len(packages)
    print(f"connecting to MongoDB; seeding {len(packages)} package(s)...", flush=True)
    cfg = load_settings()
    state = await State.connect(cfg.mongodb_uri, cfg.mongodb_database)
    client = GovInfoClient(cfg.govinfo_base_url, cfg.govinfo_api_key, cfg.fetch_concurrency)
    try:
        available = {
            str(package["packageId"]): package
            for package in await client.packages()
            if package.get("packageId")
        }
        missing = [package_id for package_id, _ in packages if package_id not in available]
        if missing:
            raise RuntimeError(f"Packages not found in GovInfo: {', '.join(missing)}")
        for package_id, year in packages:
            await state.set_package(
                package_id,
                status="completed",
                version=package_version(available[package_id]),
                edition_year=year,
            )
        seeded = len(packages)
        print("MongoDB package seed complete", flush=True)
        return seeded
    finally:
        await client.close()
        state.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed completed GovInfo packages into MongoDB")
    parser.add_argument("--package-id", action="append", dest="package_ids",
                        help="Completed package ID; may be supplied more than once")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    try:
        count = asyncio.run(seed(args.package_ids or list(DEFAULT_PACKAGE_IDS), args.dry_run))
    except (ConfigError, RuntimeError) as exc:
        parser.error(str(exc))
    action = "validated" if args.dry_run else "seeded"
    print(f"{action} {count} completed package record(s)")


if __name__ == "__main__":
    main()
