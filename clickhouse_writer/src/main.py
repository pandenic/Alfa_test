"""ClickHouse writer service — entry point.

Reads from two Kafka topics:
  1. ``orderlog``  — raw orderlog events  -> ``stream_analytics.orderlog``
  2. ``orderbook`` — aggregated snapshots  -> ``stream_analytics.orderbook``

Performs batch inserts for efficiency.
"""

from __future__ import annotations

import json
import logging
import signal
import time
from typing import Any

import structlog
from confluent_kafka import Consumer

from src.config import settings
from src.services.clickhouse_service import flush_orderbook, flush_orderlog, get_ch_client

_running = True


def configure_logging(log_level: str) -> None:
    """Configure structlog with JSON rendering."""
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
    """Entry point for the ClickHouse writer service."""
    configure_logging(settings.log_level)
    logger = structlog.get_logger()

    logger.info(
        "service_starting",
        kafka=settings.kafka_bootstrap,
        orderlog_topic=settings.orderlog_topic,
        orderbook_topic=settings.orderbook_topic,
        clickhouse=f"{settings.ch_host}:{settings.ch_port}",
    )

    ch_client = get_ch_client(settings.ch_host, settings.ch_port)

    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": settings.consumer_group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
            "auto.commit.interval.ms": 5000,
        },
    )
    consumer.subscribe([settings.orderlog_topic, settings.orderbook_topic])

    orderlog_batch: list[list[Any]] = []
    orderbook_batch: list[list[Any]] = []
    last_flush = time.monotonic()
    total_orderlog = 0
    total_orderbook = 0

    try:
        while _running:
            msg = consumer.poll(timeout=0.5)

            now = time.monotonic()
            should_flush = (now - last_flush) >= settings.flush_interval_sec

            if msg is not None and not msg.error():
                topic = msg.topic()
                try:
                    data: dict[str, Any] = json.loads(
                        msg.value().decode("utf-8"),
                    )
                except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                    logger.error("decode_error", topic=topic, error=str(exc))
                    continue

                if topic == settings.orderlog_topic:
                    orderlog_batch.append(
                        [
                            data.get("idx", 0),
                            data.get("DateTime", 0),
                            data.get("OrderID", 0),
                            data.get("Price", 0.0),
                            data.get("Size", 0),
                            data.get("Action", 0),
                            data.get("Side", ""),
                            data.get("DealID", 0),
                            data.get("DealPrice", 0.0),
                        ],
                    )
                    total_orderlog += 1
                elif topic == settings.orderbook_topic:
                    orderbook_batch.append(
                        [
                            data.get("orderlog_idx", 0),
                            data.get("best_bid"),
                            data.get("best_ask"),
                            data.get("mid_price"),
                            data.get("avg_mid_60"),
                        ],
                    )
                    total_orderbook += 1
            elif msg is not None and msg.error():
                error_str = str(msg.error())
                if "PARTITION_EOF" not in error_str:
                    logger.error("consumer_error", error=error_str)

            if (
                len(orderlog_batch) >= settings.batch_size
                or len(orderbook_batch) >= settings.batch_size
                or should_flush
            ):
                try:
                    flush_orderlog(ch_client, orderlog_batch)
                    flush_orderbook(ch_client, orderbook_batch)
                except Exception as exc:
                    logger.error("flush_error", error=str(exc))
                orderlog_batch.clear()
                orderbook_batch.clear()
                last_flush = now

    except KeyboardInterrupt:
        logger.info("interrupted")
    finally:
        try:
            flush_orderlog(ch_client, orderlog_batch)
            flush_orderbook(ch_client, orderbook_batch)
        except Exception as exc:
            logger.error("final_flush_error", error=str(exc))
        consumer.close()
        logger.info(
            "service_stopped",
            total_orderlog=total_orderlog,
            total_orderbook=total_orderbook,
        )


if __name__ == "__main__":
    main()
