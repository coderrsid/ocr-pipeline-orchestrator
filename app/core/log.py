import logging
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


def bind(**ctx):
    """Bind trace_id/job_id/page/stage/attempt/worker to the current task context."""
    bind_contextvars(**ctx)


def get(name: str | None = None):
    return structlog.get_logger(name)
