import logging
import re
import secrets
import sys

import structlog
from structlog.contextvars import bind_contextvars

structlog.configure(
    processors=[
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.format_exc_info,
        structlog.processors.JSONRenderer(),
    ],
    wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
    logger_factory=structlog.PrintLoggerFactory(file=sys.stdout),
    cache_logger_on_first_use=True,
)


_TP = re.compile(r"00-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}")


def trace_id_from(traceparent: str | None) -> str:
    """The trace id of a valid W3C traceparent, else a fresh 16-byte id."""
    m = _TP.fullmatch((traceparent or "").strip())
    return m[1] if m and set(m[1]) != {"0"} and set(m[2]) != {"0"} else secrets.token_hex(16)


def bind(**ctx):
    """Bind trace_id/job_id/page/stage/attempt/worker to the current task context."""
    bind_contextvars(**ctx)


def get(name: str | None = None):
    return structlog.get_logger(name)
