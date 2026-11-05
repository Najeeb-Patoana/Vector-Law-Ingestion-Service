from __future__ import annotations

import logging
import re
import traceback

_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"((?:api[_-]?key|apikey|access[_-]?token|token|password|secret)=)[^&\s'\"<>]+", re.I), r"\1***"),
    (re.compile(r"((?:api-key|x-api-key)['\"]?\s*[:=]\s*['\"]?)[^'\"\s,;}&]+", re.I), r"\1***"),
    (re.compile(r"(Bearer\s+)[A-Za-z0-9._~+/=-]+", re.I), r"\1***"),
    (re.compile(r"(mongodb(?:\+srv)?://[^:/@\s]+:)[^@\s]+(@)", re.I), r"\1***\2"),
)


class Redactor:
    """Removes known secret values and common credential patterns from text."""

    def __init__(self) -> None:
        self._secrets: set[str] = set()

    def register(self, *values: str | None) -> None:
        for value in values:
            if value and len(value) >= 6:
                self._secrets.add(value)

    def __call__(self, text: str) -> str:
        for secret in sorted(self._secrets, key=len, reverse=True):
            text = text.replace(secret, "***")
        for pattern, replacement in _RULES:
            text = pattern.sub(replacement, text)
        return text


REDACTOR = Redactor()


def safe(text: object) -> str:
    return REDACTOR(str(text))


class _RedactingFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = REDACTOR(record.getMessage())
        record.args = ()
        if record.exc_info:
            # Format the traceback here so exception text (which can contain URLs) is redacted too.
            record.exc_text = REDACTOR("".join(traceback.format_exception(*record.exc_info)))
            record.exc_info = None
        if record.stack_info:
            record.stack_info = REDACTOR(record.stack_info)
        return True


def setup_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    handler.addFilter(_RedactingFilter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
    for name in ("httpx", "httpcore", "qdrant_client", "urllib3", "motor", "pymongo"):
        logging.getLogger(name).setLevel(logging.WARNING)