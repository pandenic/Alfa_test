"""ClickHouse connection and batch-insert helpers."""

from __future__ import annotations

import time
from typing import Any

import clickhouse_connect
import structlog
from clickhouse_connect.driver import Client

logger: structlog.stdlib.BoundLogger = structlog.get_logger()


def get_ch_client(host: str, port: int) -> Client:
    """Create a ClickHouse client with retries (up to 30 attempts, 2 s apart)."""
    for attempt in range(30):
        try:
            client = clickhouse_connect.get_client(host=host, port=port)
            client.command("SELECT 1")
            logger.info("clickhouse_connected", host=host, port=port)
            return client
        except Exception as exc:
            logger.warning(
                "clickhouse_connect_retry",
                attempt=attempt + 1,
                error=str(exc),
            )
            time.sleep(2)
    msg = "Failed to connect to ClickHouse"
    raise RuntimeError(msg)


def flush_orderlog(client: Client, batch: list[list[Any]]) -> None:
    """Insert a batch of orderlog rows into ClickHouse."""
    if not batch:
        return
    client.insert(
        "stream_analytics.orderlog",
        batch,
        column_names=[
            "idx",
            "DateTime",
            "OrderID",
            "Price",
            "Size",
            "Action",
            "Side",
            "DealID",
            "DealPrice",
        ],
    )
    logger.info("orderlog_flushed", rows=len(batch))


def flush_orderbook(client: Client, batch: list[list[Any]]) -> None:
    """Insert a batch of orderbook rows into ClickHouse."""
    if not batch:
        return
    client.insert(
        "stream_analytics.orderbook",
        batch,
        column_names=[
            "orderlog_idx",
            "best_bid",
            "best_ask",
            "mid_price",
            "avg_mid_60",
        ],
    )
    logger.info("orderbook_flushed", rows=len(batch))
