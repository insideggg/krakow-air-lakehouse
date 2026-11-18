"""Structured logs with structlog.

One configuration serves two readers:
- a terminal (you, locally): colored, aligned key=value lines;
- Cloud Logging (the hosted job): one JSON object per line, with `severity`
  and `message`, the two keys it reads.

Third-party libraries log through the standard `logging` module. Their lines
pass through the same processors, so every line has one format.
"""

import logging
import sys

import structlog
from structlog.typing import EventDict, Processor, WrappedLogger


def _cloud_logging_keys(_: WrappedLogger, __: str, event_dict: EventDict) -> EventDict:
    """structlog says `level` and `event`; Cloud logging reads `severity` and `message`"""
    event_dict["severity"] = str(event_dict.pop("level", "info")).upper()
    event_dict["message"] = event_dict.pop("event", "")
    return event_dict


def configure_logging(level: int = logging.INFO, *, json_output: bool | None = None) -> None:
    """Call once, at the entrypoint. JSON unless stdout is a terminal"""
    if json_output is None:
        json_output = not sys.stdout.isatty()

    # Runs for every line, ours and third-party
    shared: list[Processor] = [
        structlog.contextvars.merge_contextvars,  # adds keys bound with bound_contextvars()
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
    ]
    render: list[Processor] = (
        [
            structlog.processors.dict_tracebacks,  # an exception becomes structured JSON
            _cloud_logging_keys,
            structlog.processors.JSONRenderer(ensure_ascii=False),
        ]
        if json_output
        else [structlog.dev.ConsoleRenderer()]
    )

    structlog.configure(
        processors=[*shared, structlog.stdlib.ProcessorFormatter.wrap_for_formatter],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )
    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared,
        processors=[structlog.stdlib.ProcessorFormatter.remove_processors_meta, *render],
    )
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)
    logging.basicConfig(level=level, handlers=[handler], force=True)

    # httpx logs every request as INFO: 29 lines an hour that say "200 ok"
    # Retries and failures are logged by gios.py and ingest.py instead.
    logging.getLogger("httpx").setLevel(logging.WARNING)
