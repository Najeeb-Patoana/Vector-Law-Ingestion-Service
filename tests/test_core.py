from datetime import datetime, time
from zoneinfo import ZoneInfo

from vector_law_ingestion.embedding import EmbeddingClient
from vector_law_ingestion.logsafe import REDACTOR, safe
from vector_law_ingestion.pipeline import health_problem, select_packages
from vector_law_ingestion.state import GranuleUpdate
from vector_law_ingestion.textproc import (
    TARGET_CHARS,
    chunk_text,
    clean_html,
    content_version,
    package_version,
    point_id,
)
from vector_law_ingestion.util import Window

KARACHI = ZoneInfo("Asia/Karachi")


def test_chunks_keep_every_token_and_respect_size():
    words = [f"tok{i:05d}" for i in range(4000)]
    paragraphs = [" ".join(words[i:i + 37]) for i in range(0, len(words), 37)]
    chunks = chunk_text("\n\n".join(paragraphs))
    assert chunks
    assert all(chunk.strip() for chunk in chunks)
    assert all(len(chunk) <= TARGET_CHARS for chunk in chunks)
    tokens = set(" ".join(chunks).split())
    assert set(words) - tokens == set()


def test_point_id_is_stable_and_distinct_per_chunk_and_granule():
    first = point_id("USCODE-2024-title1-section1", 0)
    assert first == point_id("USCODE-2024-title1-section1", 0)
    assert first != point_id("USCODE-2024-title1-section1", 1)
    assert first != point_id("USCODE-2024-title1-section2", 0)


def test_content_version_changes_with_content():
    base = {
        "granuleId": "G1",
        "dateIssued": "2024-01-01",
        "lastModified": "2024-01-02T00:00:00Z",
        "updateDate": "2024-01-02",
        "revision": "0",
    }
    assert content_version(base) == content_version(dict(base))
    assert content_version(base) != content_version({**base, "lastModified": "2024-02-02T00:00:00Z"})


def test_package_version_changes_with_content():
    base = {
        "packageId": "USCODE-2024-title1",
        "dateIssued": "2024-01-01",
        "lastModified": "2024-01-02T00:00:00Z",
    }
    assert package_version(base) == package_version(dict(base))
    assert package_version(base) != package_version({**base, "lastModified": "2024-03-01T00:00:00Z"})


def test_clean_html_keeps_paragraph_breaks():
    out = clean_html("<html><body><p>First paragraph.</p><p>Second paragraph.</p></body></html>")
    lines = [line.strip() for line in out.splitlines() if line.strip()]
    assert "First paragraph." in lines
    assert "Second paragraph." in lines


def test_safe_redacts_api_keys_in_urls_and_registered_secrets():
    REDACTOR.register("sekret-value-42")
    text = safe("GET https://api.govinfo.gov/x?api_key=ABC123XYZ failed with sekret-value-42")
    assert "ABC123XYZ" not in text
    assert "sekret-value-42" not in text


def test_window_contains_handles_midnight_crossing():
    window = Window(KARACHI, time(15, 0), time(1, 0))
    assert window.contains(datetime(2024, 1, 1, 15, 30, tzinfo=KARACHI))
    assert window.contains(datetime(2024, 1, 1, 23, 0, tzinfo=KARACHI))
    assert window.contains(datetime(2024, 1, 2, 0, 30, tzinfo=KARACHI))
    assert not window.contains(datetime(2024, 1, 2, 2, 0, tzinfo=KARACHI))
    assert not window.contains(datetime(2024, 1, 1, 14, 59, tzinfo=KARACHI))


def test_selection_is_newest_year_first_then_package_order():
    packages = [
        {"packageId": "USCODE-2023-title2"},
        {"packageId": "USCODE-2024-title2", "editionYear": "2024"},
        {"packageId": "USCODE-2024-title1"},
        {"packageId": "weird-package"},
    ]
    ordered = [pkg["packageId"] for _, pkg in select_packages(packages, None, 0)]
    assert ordered == [
        "USCODE-2024-title1",
        "USCODE-2024-title2",
        "USCODE-2023-title2",
        "weird-package",
    ]
    only_2023 = [pkg["packageId"] for _, pkg in select_packages(packages, frozenset({"2023"}), 0)]
    assert only_2023 == ["USCODE-2023-title2"]
    assert len(select_packages(packages, None, 1)) == 1


def test_health_requires_2xx_and_status_healthy():
    assert health_problem(200, '{"status": "healthy"}') is None
    assert health_problem(200, '{"status": "loading"}') is not None
    assert health_problem(503, '{"status": "healthy"}') is not None
    assert health_problem(200, "not json") is not None


def test_embedding_client_uses_bearer_api_key():
    client = EmbeddingClient("https://embedding.test/v1/embeddings", "secret-key", "model", 2, 1, 1)
    try:
        assert client._headers["Authorization"] == "Bearer secret-key"
    finally:
        import asyncio
        asyncio.run(client.close())


def test_granule_update_rejects_unknown_status():
    try:
        GranuleUpdate("G1", "cv", "bogus")
    except ValueError:
        return
    raise AssertionError("expected ValueError for an unknown status")