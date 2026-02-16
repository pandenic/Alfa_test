"""Stream processor (consumer) service — entry point.

Reads orderlog events from a Kafka topic, maintains an in-memory
order book, tracks best bid/ask prices and a 60-update sliding
average of mid-price.  Publishes orderbook snapshots to a second
Kafka topic for downstream consumers (e.g. ClickHouse writer).
"""

from __future__ import annotations

import json
import logging
import signal
from typing import Any

import structlog

from src.config import settings
from src.services.kafka_helpers import (
    create_consumer,
    create_producer,
    delivery_callback,
    ensure_topic,
)
from src.services.orderbook import OrderBook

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
    """Entry point for the stream processor."""
    configure_logging(settings.log_level)
    logger = structlog.get_logger()

    logger.info(
        "service_starting",
        kafka=settings.kafka_bootstrap,
        input_topic=settings.input_topic,
        output_topic=settings.output_topic,
    )

    ensure_topic(settings.kafka_bootstrap, settings.output_topic)
    consumer = create_consumer(
        settings.kafka_bootstrap,
        settings.consumer_group,
        settings.input_topic,
    )
    producer = create_producer(settings.kafka_bootstrap)
    book = OrderBook()

    events_processed = 0
    updates_emitted = 0

    try:
        while _running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error("consumer_error", error=str(msg.error()))
                continue

            try:
                event: dict[str, Any] = json.loads(msg.value().decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                logger.error("message_decode_error", error=str(exc))
                continue

            state = book.process_event(event)
            events_processed += 1

            if state is not None:
                updates_emitted += 1
                logger.info(
                    "orderbook_update",
                    best_bid=state.best_bid,
                    best_ask=state.best_ask,
                    mid_price=(
                        round(state.mid_price, 6) if state.mid_price else None
                    ),
                    avg_mid_60=(
                        round(state.avg_mid_60, 6) if state.avg_mid_60 else None
                    ),
                    orderlog_idx=state.orderlog_idx,
                    active_orders=book.active_order_count,
                )

                snapshot = {
                    "best_bid": state.best_bid,
                    "best_ask": state.best_ask,
                    "mid_price": state.mid_price,
                    "avg_mid_60": state.avg_mid_60,
                    "orderlog_idx": state.orderlog_idx,
                }
                producer.produce(
                    settings.output_topic,
                    key=b"GAZP",
                    value=json.dumps(snapshot).encode("utf-8"),
                    callback=delivery_callback,
                )

            if events_processed % 10000 == 0:
                producer.flush()
                logger.info(
                    "progress",
                    events_processed=events_processed,
                    updates_emitted=updates_emitted,
                    active_orders=book.active_order_count,
                )

    except KeyboardInterrupt:
        logger.info("interrupted")
    finally:
        final_state = book.flush()
        if final_state is not None:
            logger.info(
                "final_orderbook_state",
                best_bid=final_state.best_bid,
                best_ask=final_state.best_ask,
            )
        producer.flush()
        consumer.close()
        logger.info(
            "service_stopped",
            events_processed=events_processed,
            updates_emitted=updates_emitted,
        )


if __name__ == "__main__":
    main()
