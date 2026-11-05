import hashlib, os, re, subprocess, sys
from collections import defaultdict

import httpx
from vector_law_ingestion.textproc import point_id

COL = "vector_law"
DELETE = os.environ.get("DELETE") == "1"
SNAPSHOT = os.environ.get("SNAPSHOT") == "1"  # set only after a home snapshot exists
LIMIT = os.environ.get("LIMIT", "1")          # packages the dry run covers
CU, CK = os.environ["QDRANT_URL"], os.environ["QDRANT_API_KEY"]
HU, HK = os.environ["QDRANT_HOME_URL"], os.environ["QDRANT_HOME_API_KEY"]


def client(key):
    return httpx.Client(timeout=120, headers={"api-key": key, "ngrok-skip-browser-warning": "1"})


def digest(text):
    return hashlib.sha256((text or "").encode()).hexdigest()


def chunks(xs, n):
    for i in range(0, len(xs), n):
        yield xs[i:i + n]


def scroll(base, key, pkg):
    flt = {"must": [{"key": "packageId", "match": {"value": pkg}}]}
    out, offset = {}, None
    with client(key) as c:
        while True:
            body = {"filter": flt, "limit": 500, "with_payload": True, "with_vector": False}
            if offset is not None:
                body["offset"] = offset
            r = c.post(f"{base}/collections/{COL}/points/scroll", json=body)
            r.raise_for_status()
            res = r.json()["result"]
            out.update({str(p["id"]): p.get("payload") or {} for p in res["points"]})
            offset = res.get("next_page_offset")
            if offset is None:
                return out


def facet(base, key):
    with client(key) as c:
        r = c.post(f"{base}/collections/{COL}/facet",
                   json={"key": "packageId", "limit": 5000, "exact": True})
    r.raise_for_status()
    return {h["value"]: h["count"] for h in r.json()["result"]["hits"]}


def dry_run_chunks():
    proc = subprocess.Popen(
        [sys.executable, "-m", "vector_law_ingestion", "--dry-run",
         "--years", "2024", "--limit-packages", LIMIT],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
    out = defaultdict(dict)
    seen = 0
    for line in proc.stdout:
        m = re.search(r"\[dry-run\] (\S+) (\S+) chunks=(\d+)", line)
        if m:
            out[m.group(1)][m.group(2)] = int(m.group(3))
            seen += 1
            if seen % 50 == 0:
                print(f"  dry run: {seen} granules counted", flush=True)
    if proc.wait() != 0:
        sys.exit(f"STOP: dry run exited {proc.returncode}")
    print(f"  dry run: {seen} granules counted across {len(out)} packages", flush=True)
    return out


def check(dry, cloud, home):
    by_g = defaultdict(list)
    for i, p in cloud.items():
        by_g[p["granuleId"]].append((i, p))
    bad = []
    for g, items in by_g.items():
        n = len(items)
        totals = {int(p["totalChunks"]) for _, p in items}
        idxs = sorted(int(p["chunkIndex"]) for _, p in items)
        if totals != {n} or idxs != list(range(n)) or dry.get(g) != n:
            bad.append((g, n, dry.get(g)))
    cloud_key = {(p["granuleId"], int(p["chunkIndex"])): i for i, p in cloud.items()}
    ids_ok = all(i == point_id(p["granuleId"], int(p["chunkIndex"])) for i, p in cloud.items())
    only = [i for i in home if i not in cloud]
    orphans = [i for i in only
               if (home[i]["granuleId"], int(home[i]["chunkIndex"])) not in cloud_key]
    shared = [i for i in home if i in cloud]
    text_ok = all(digest(home[i].get("text")) == digest(cloud[i].get("text")) for i in shared)
    gates = [
        ("cloud granules match chunker", not bad and set(dry) == set(by_g)),
        ("cloud ids follow point_id", ids_ok),
        ("home holds every cloud point", set(cloud) <= set(home)),
        ("every home-only point has a cloud twin", not orphans),
        ("shared points have identical text on both targets", text_ok),
    ]
    return gates, only, bad


def main():
    cf, hf = facet(CU, CK), facet(HU, HK)
    diff = {k: hf.get(k, 0) - cf.get(k, 0) for k in set(cf) | set(hf)
            if hf.get(k, 0) != cf.get(k, 0)}
    print(f"packages with count mismatch: {len(diff)} net={sum(diff.values()):+d}")
    for k, v in sorted(diff.items(), key=lambda kv: -abs(kv[1])):
        print(f"   {k}: {v:+d}")
    if not diff:
        print("nothing to do")
        return

    dry_all = dry_run_chunks()
    plan, blocked = {}, []
    for pkg in sorted(diff):
        dry = dry_all.get(pkg)
        if not dry:
            print(f"BLOCK {pkg}: dry run did not cover it (raise LIMIT)")
            blocked.append(pkg)
            continue
        cloud, home = scroll(CU, CK, pkg), scroll(HU, HK, pkg)
        gates, only, bad = check(dry, cloud, home)
        print(f"\n{pkg}: cloud={len(cloud)} home={len(home)} home-only={len(only)}")
        for g in bad[:3]:
            print(f"   granule mismatch: {g}")
        for name, ok in gates:
            print(("PASS " if ok else "FAIL ") + name)
        if all(ok for _, ok in gates) and only:
            plan[pkg] = (only, cloud)
        else:
            blocked.append(pkg)

    if blocked:
        sys.exit(f"STOP: blocked {blocked}; nothing deleted")
    total = sum(len(o) for o, _ in plan.values())
    print(f"\nplan: delete {total} home-only points across {len(plan)} packages")
    if not DELETE:
        print("DRY RUN: nothing deleted. Re-run with -e DELETE=1 -e SNAPSHOT=1 -e LIMIT=12")
        return
    if not SNAPSHOT:
        sys.exit("STOP: take a home snapshot first, then add -e SNAPSHOT=1")

    with client(HK) as c:
        for pkg, (only, _) in plan.items():
            for batch in chunks(only, 500):
                r = c.post(f"{HU}/collections/{COL}/points/delete?wait=true",
                           json={"points": batch})
                r.raise_for_status()
    for pkg, (_, cloud) in plan.items():
        after = scroll(HU, HK, pkg)
        ok = set(after) == set(cloud)
        print(f"{pkg}: home after={len(after)} cloud={len(cloud)} {'PASS' if ok else 'FAIL'}")
        if not ok:
            sys.exit("STOP: post-delete mismatch")
    print("done")


if __name__ == "__main__":
    main()
