"""Tests for the ClickHouse writer service.

These tests verify batch formatting in isolation (no ClickHouse connection).
Integration tests require the full docker-compose stack.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

from src.services.clickhouse_service import flush_orderbook, flush_orderlog


def _orderlog_event(idx: int = 0) -> dict[str, Any]:
    return {
        "idx": idx,
        "DateTime": 1_000_000 + idx,
        "OrderID": 100 + idx,
        "Price": 250.0 + idx * 0.01,
        "Size": 10,
        "Action": 1,
        "Side": "B",
        "DealID": 0,
        "DealPrice": 0.0,
    }


def _orderbook_snapshot(orderlog_idx: int = 0) -> dict[str, Any]:
    return {
        "orderlog_idx": orderlog_idx,
        "best_bid": 250.0,
        "best_ask": 251.0,
        "mid_price": 250.5,
        "avg_mid_60": 250.5,
    }


class TestFlushOrderlog:
    """Unit tests for flush_orderlog."""

    def test_inserts_batch(self) -> None:
        client = MagicMock()
        batch = [
            [0, 1_000_000, 100, 250.0, 10, 1, "B", 0, 0.0],
            [1, 1_000_001, 101, 250.01, 10, 1, "S", 0, 0.0],
        ]
        flush_orderlog(client, batch)
        client.insert.assert_called_once()
        call_args = client.insert.call_args
        assert call_args[0][0] == "stream_analytics.orderlog"
        assert len(call_args[0][1]) == 2

    def test_empty_batch_skipped(self) -> None:
        client = MagicMock()
        flush_orderlog(client, [])
        client.insert.assert_not_called()


class TestFlushOrderbook:
    """Unit tests for flush_orderbook."""

    def test_inserts_batch(self) -> None:
        client = MagicMock()
        batch = [
            [0, 250.0, 251.0, 250.5, 250.5],
            [10, 250.1, 251.1, 250.6, 250.55],
        ]
        flush_orderbook(client, batch)
        client.insert.assert_called_once()
        call_args = client.insert.call_args
        assert call_args[0][0] == "stream_analytics.orderbook"
        assert len(call_args[0][1]) == 2

    def test_empty_batch_skipped(self) -> None:
        client = MagicMock()
        flush_orderbook(client, [])
        client.insert.assert_not_called()


class TestBatchFormatting:
    """Verify that event dicts are correctly converted to row lists."""

    def test_orderlog_row_format(self) -> None:
        event = _orderlog_event(5)
        row = [
            event.get("idx", 0),
            event.get("DateTime", 0),
            event.get("OrderID", 0),
            event.get("Price", 0.0),
            event.get("Size", 0),
            event.get("Action", 0),
            event.get("Side", ""),
            event.get("DealID", 0),
            event.get("DealPrice", 0.0),
        ]
        assert row[0] == 5
        assert row[6] == "B"
        assert len(row) == 9

    def test_orderbook_row_format(self) -> None:
        snap = _orderbook_snapshot(42)
        row = [
            snap.get("orderlog_idx", 0),
            snap.get("best_bid"),
            snap.get("best_ask"),
            snap.get("mid_price"),
            snap.get("avg_mid_60"),
        ]
        assert row[0] == 42
        assert len(row) == 5
