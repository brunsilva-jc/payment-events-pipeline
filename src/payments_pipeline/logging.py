import sys

from loguru import logger


def setup_logging(level: str = "INFO", json: bool = True) -> None:
    """Structured logs: one JSON object per line, ready for ELK / Splunk ingestion.

    Use ``logger.bind(event_id=..., partition=..., offset=...)`` so every line carries
    the correlation fields needed to trace a single event across services.
    """
    logger.remove()
    logger.add(sys.stdout, level=level, serialize=json, backtrace=False, diagnose=False)
