import argparse
import asyncio
import re

if __package__:
    from .app import db_close, db_init, seed_completed_packages
else:
    from app import db_close, db_init, seed_completed_packages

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
    await db_init()
    try:
        seeded = await seed_completed_packages(packages)
        print("MongoDB package seed complete", flush=True)
        return seeded
    finally:
        await db_close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed completed GovInfo packages into MongoDB")
    parser.add_argument("--package-id", action="append", dest="package_ids",
                        help="Completed package ID; may be supplied more than once")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    count = asyncio.run(seed(args.package_ids or list(DEFAULT_PACKAGE_IDS), args.dry_run))
    action = "validated" if args.dry_run else "seeded"
    print(f"{action} {count} completed package record(s)")


if __name__ == "__main__":
    main()
