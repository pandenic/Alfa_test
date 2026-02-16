"""Kafka transport service — entry point.

Bridges the REST service and Kafka: fetches orderlog records via HTTP
and publishes them into a Kafka topic for downstream consumers.

On startup the service performs gap recovery:
  1. Determine the index of the last record already in Kafka.
  2. Fetch the batch ``[last+1 .. last+BATCH_AHEAD]`` via ``GET /orderlog``.
  3. Subscribe to the live stream via ``GET /online?from=<next>``
     and keep forwarding records until stopped.
"""

from __future__ import annotations

import json
import logging
import signal
from typing import Any

import httpx
import structlog

from src.config import settings
from src.services.kafka_service import (
    create_producer,
    ensure_topic,
    get_last_idx,
    produce_record,
)
from src.services.rest_client import fetch_batch, wait_for_rest_service

_running = True


def configure_logging(log_level: str) -> None:
    """Configure structlog with JSON rendering and log-level filtering."""
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(
            logging.getLevelNamesMapping()[log_level],
        ),
    )


def _handle_signal(signum: int, _frame: Any) -> None:
    global _running
    structlog.get_logger().info("shutdown_signal", signal=signum)
    _running = False


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


def main() -> None:
    """Entry point for the Kafka transport service."""
    configure_logging(settings.log_level)
    logger = structlog.get_logger()

    logger.info(
        "service_starting",
        kafka=settings.kafka_bootstrap,
        topic=settings.kafka_topic,
        rest_url=settings.rest_service_url,
        rest_prefix=settings.rest_api_prefix,
        symbol=settings.symbol,
    )

    wait_for_rest_service(settings.rest_service_url, settings.rest_api_prefix)
    ensure_topic(settings.kafka_bootstrap, settings.kafka_topic)
    producer = create_producer(settings.kafka_bootstrap)

    last_idx = get_last_idx(settings.kafka_bootstrap, settings.kafka_topic)
    start_from = 0 if last_idx is None else last_idx + 1
    batch_end = start_from + settings.batch_ahead

    logger.info(
        "gap_recovery",
        last_idx_in_kafka=last_idx,
        batch_from=start_from,
        batch_to=batch_end,
    )

    total_sent = 0
    try:
        records = fetch_batch(
            settings.rest_service_url,
            settings.rest_api_prefix,
            settings.symbol,
            start_from,
            batch_end,
        )
        for rec in records:
            if not _running:
                break
            produce_record(producer, settings.kafka_topic, rec)
            total_sent += 1
            if total_sent % 10000 == 0:
                producer.flush()
                logger.info("batch_progress", sent=total_sent)
        producer.flush()
        logger.info("batch_phase_done", sent=total_sent)
    except httpx.HTTPStatusError as exc:
        logger.error(
            "batch_fetch_failed",
            status=exc.response.status_code,
            detail=str(exc),
        )

    if not _running:
        producer.flush()
        logger.info("service_stopped", total_sent=total_sent)
        return

    online_from = batch_end
    logger.info("online_phase_start", from_pos=online_from)

    try:
        with httpx.stream(
            "GET",
            f"{settings.rest_service_url}{settings.rest_api_prefix}/online",
            params={"symbol": settings.symbol, "from": online_from},
            timeout=None,
        ) as response:
            response.raise_for_status()
            for line in response.iter_lines():
                if not _running:
                    break
                line = line.strip()
                if not line:
                    continue
                try:
                    record: dict[str, Any] = json.loads(line)
                except json.JSONDecodeError as exc:
                    logger.error("online_decode_error", error=str(exc))
                    continue

                produce_record(producer, settings.kafka_topic, record)
                total_sent += 1
                if total_sent % 10000 == 0:
                    producer.flush()
                    logger.info("online_progress", sent=total_sent)
    except httpx.ReadError:
        logger.warning("online_stream_disconnected")
    except httpx.HTTPStatusError as exc:
        logger.error("online_stream_error", status=exc.response.status_code)

    producer.flush()
    logger.info("service_stopped", total_sent=total_sent)


if __name__ == "__main__":
    main()
