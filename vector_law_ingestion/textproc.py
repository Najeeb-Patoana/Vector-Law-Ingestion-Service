from __future__ import annotations

import hashlib
import html
import json
import re
import uuid

SCHEMA_VERSION = "2"  # bump when parsing or chunking changes; forces re-ingestion of everything
TARGET_CHARS = 2048
OVERLAP_CHARS = 400

_DROP_BLOCKS = re.compile(r"<(script|style)\b[^>]*>.*?</\1\s*>", re.I | re.S)
_COMMENTS = re.compile(r"<!--.*?-->", re.S)
_BREAKS = re.compile(r"<br\s*/?>", re.I)
_BLOCKS = re.compile(r"</?(?:p|div|h[1-6]|li|ul|ol|tr|table|section|blockquote|pre)\b[^>]*>", re.I)
_TAGS = re.compile(r"<[^>]+>")
_SPACES = re.compile(r"[ \t\r\f\v]+")
_BLANK_LINES = re.compile(r"\n{3,}")
_WHITESPACE = re.compile(r"\s")
# Preferred cut points, tried in order. The integer is how many characters of the separator to keep.
_CUTS = (("\n\n", 0), ("\n", 0), (". ", 1), ("; ", 1), (" ", 0))


def clean_html(raw: str) -> str:
    text = _COMMENTS.sub("", _DROP_BLOCKS.sub("", raw or ""))
    text = _BLOCKS.sub("\n\n", _BREAKS.sub("\n", text))
    text = html.unescape(_TAGS.sub("", text)).replace("\xa0", " ")
    lines = (_SPACES.sub(" ", line).strip() for line in text.split("\n"))
    return _BLANK_LINES.sub("\n\n", "\n".join(lines)).strip()


def citation(raw: str, granule_id: str) -> str:
    for key in ("expcite", "itempath"):
        match = re.search(rf"<!--\s*{key}:(.+?)-->", raw or "", re.S)
        if match:
            value = " ".join(match.group(1).replace("!@!", " > ").split())
            if value:
                return value
    return granule_id


def _normalize(text: str) -> str:
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    text = _SPACES.sub(" ", text)
    return _BLANK_LINES.sub("\n\n", text).strip()


def _cut(flat: str, low: int, high: int) -> int:
    window = flat[low:high]
    for separator, keep in _CUTS:
        position = window.rfind(separator)
        if position != -1:
            return low + position + keep
    return high


def _next_start(flat: str, end: int) -> int:
    start = end - OVERLAP_CHARS
    if start > 0 and not flat[start - 1].isspace():
        match = _WHITESPACE.search(flat, start, end)
        if match:
            start = match.end()
    return start


def chunk_text(text: str) -> list[str]:
    """Split into overlapping chunks. Every character of the input lands in at least one chunk."""
    flat = _normalize(text)
    if not flat:
        return []
    chunks: list[str] = []
    start = 0
    while len(flat) - start > TARGET_CHARS:
        # Search for a cut only in the back half of the window so every step makes real progress.
        end = _cut(flat, start + TARGET_CHARS // 2, start + TARGET_CHARS)
        piece = flat[start:end].strip()
        if piece:
            chunks.append(piece)
        start = _next_start(flat, end)
    tail = flat[start:].strip()
    if tail:
        chunks.append(tail)
    return chunks


def point_id(granule_id: str, chunk_index: int) -> str:
    # Same derivation as the original script, so existing points are overwritten rather than duplicated.
    digest = hashlib.md5(f"govinfo-{granule_id}-chunk-{chunk_index}:0".encode(),
                         usedforsecurity=False).hexdigest()
    return str(uuid.UUID(hex=digest, version=4))


def content_version(granule: dict) -> str:
    fields = {key: granule.get(key) for key in ("granuleId", "dateIssued", "lastModified", "updateDate", "revision")}
    fields["schema"] = SCHEMA_VERSION
    return hashlib.sha256(json.dumps(fields, sort_keys=True, default=str).encode()).hexdigest()


def package_version(pkg: dict) -> str:
    fields = {"id": pkg.get("packageId"), "lastModified": pkg.get("lastModified"),
              "dateIssued": pkg.get("dateIssued"), "schema": SCHEMA_VERSION}
    return hashlib.sha256(json.dumps(fields, sort_keys=True, default=str).encode()).hexdigest()