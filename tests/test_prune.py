import json

import httpx
import pytest

from vector_law_ingestion import prune


@pytest.fixture
def targets(monkeypatch):
    monkeypatch.setattr(prune, "_targets",
                        lambda: (("https://cloud.test", "cloud-key"),
                                 ("https://home.test", "home-key")))


def record(monkeypatch, status=200):
    calls = []

    def handler(request):
        calls.append({"host": request.url.host, "path": request.url.path,
                      "body": json.loads(request.content)})
        return httpx.Response(status, json={"result": {}})

    real_client = httpx.Client
    monkeypatch.setattr(prune.httpx, "Client",
                        lambda **kw: real_client(transport=httpx.MockTransport(handler), **kw))
    return calls


def test_deletes_on_both_targets_with_granule_filter(monkeypatch, targets):
    calls = record(monkeypatch)
    prune.prune_granule("PKG", "G", ["a", "b"])
    assert [c["host"] for c in calls] == ["cloud.test", "home.test"]
    for c in calls:
        assert c["path"].endswith("/points/delete")
        flt = c["body"]["filter"]
        assert {"key": "packageId", "match": {"value": "PKG"}} in flt["must"]
        assert {"key": "granuleId", "match": {"value": "G"}} in flt["must"]
        assert flt["must_not"] == [{"has_id": ["a", "b"]}]


def test_empty_keep_set_removes_every_point_for_the_granule(monkeypatch, targets):
    calls = record(monkeypatch)
    prune.prune_granule("PKG", "G", [])
    assert len(calls) == 2
    assert all("must_not" not in c["body"]["filter"] for c in calls)


def test_http_error_propagates(monkeypatch, targets):
    record(monkeypatch, status=500)
    with pytest.raises(httpx.HTTPStatusError):
        prune.prune_granule("PKG", "G", ["a"])