"""One-off live check against real Qdrant. Injects one fake point into home, prunes, verifies.

Run: docker run --rm -i --env-file .env vectorlaw python - < scripts/prune_live_test.py
"""
import os
import sys
import uuid

import httpx

from vector_law_ingestion.prune import prune_granule
from vector_law_ingestion.textproc import point_id

COL = "vector_law"
PKG, G, N = "USCODE-2024-title1", "USCODE-2024-title1-chap2-sec106", 20
CU, CK = os.environ["QDRANT_URL"], os.environ["QDRANT_API_KEY"]
HU, HK = os.environ["QDRANT_HOME_URL"], os.environ["QDRANT_HOME_API_KEY"]
FLT = {"must": [{"key": "packageId", "match": {"value": PKG}},
                {"key": "granuleId", "match": {"value": G}}]}
EXPECTED = {point_id(G, i) for i in range(N)}


def client(key):
    return httpx.Client(timeout=60, headers={"api-key": key, "ngrok-skip-browser-warning": "1"})


def scroll(base, key, with_vector=False):
    with client(key) as c:
        r = c.post(f"{base}/collections/{COL}/points/scroll",
                   json={"filter": FLT, "limit": 100, "with_payload": True, "with_vector": with_vector})
    r.raise_for_status()
    return r.json()["result"]["points"]


def ids(base, key):
    return {str(p["id"]) for p in scroll(base, key)}


before_home, before_cloud = ids(HU, HK), ids(CU, CK)
if before_home != EXPECTED or before_cloud != EXPECTED:
    sys.exit(f"STOP: expected the {N} real chunk IDs on both targets before the test "
             f"(home={len(before_home)} cloud={len(before_cloud)})")

src = scroll(HU, HK, with_vector=True)[0]
fake_id = str(uuid.uuid4())
fake = {"id": fake_id, "vector": src["vector"],
        "payload": {**src["payload"], "chunkIndex": 99, "totalChunks": 99}}
with client(HK) as c:
    c.put(f"{HU}/collections/{COL}/points", params={"wait": "true"},
          json={"points": [fake]}).raise_for_status()

try:
    if fake_id not in ids(HU, HK):
        sys.exit("STOP: fake point was not inserted")
    prune_granule(PKG, G, [point_id(G, i) for i in range(N)])
finally:
    # Remove the fake point even if the prune failed. Deleting a missing ID is harmless.
    with client(HK) as c:
        c.post(f"{HU}/collections/{COL}/points/delete", params={"wait": "true"},
               json={"points": [fake_id]}).raise_for_status()

after_home, after_cloud = ids(HU, HK), ids(CU, CK)
print(f"home: before={len(before_home) + 1} after={len(after_home)}")
print(f"cloud: before={len(before_cloud)} after={len(after_cloud)}")
if after_home != EXPECTED or after_cloud != EXPECTED or fake_id in after_home:
    sys.exit("PRUNE TEST FAILED")
print("PASS prune removed the stale point and kept exactly the 20 real chunk IDs on both targets")