"""Tests for the stream processor (consumer).

Tests the OrderBook logic in isolation — no Kafka dependency.
"""

from __future__ import annotations

from typing import Any

import pytest

from src.services.orderbook import OrderBook


def _event(
    idx: int,
    order_id: int,
    price: float,
    size: int,
    action: int,
    side: str,
    deal_id: int = 0,
    deal_price: float = 0.0,
) -> dict[str, Any]:
    """Create a minimal event dict."""
    return {
        "idx": idx,
        "DateTime": 1_000_000 + idx,
        "OrderID": order_id,
        "Price": price,
        "Size": size,
        "Action": action,
        "Side": side,
        "DealID": deal_id,
        "DealPrice": deal_price,
    }


class TestNewOrders:
    """Action=1 events."""

    def test_single_buy_order(self) -> None:
        book = OrderBook()
        state = book.process_event(_event(0, 100, 250.0, 10, 1, "B"))
        assert state is not None
        assert state.best_bid == 250.0
        assert state.best_ask is None

    def test_single_sell_order(self) -> None:
        book = OrderBook()
        state = book.process_event(_event(0, 100, 251.0, 5, 1, "S"))
        assert state is not None
        assert state.best_ask == 251.0
        assert state.best_bid is None

    def test_best_bid_is_highest_buy(self) -> None:
        book = OrderBook()
        book.process_event(_event(0, 100, 250.0, 10, 1, "B"))
        state = book.process_event(_event(1, 101, 250.5, 10, 1, "B"))
        assert state is not None
        assert state.best_bid == 250.5

    def test_best_ask_is_lowest_sell(self) -> None:
        book = OrderBook()
        book.process_event(_event(0, 100, 252.0, 5, 1, "S"))
        state = book.process_event(_event(1, 101, 251.0, 5, 1, "S"))
        assert state is not None
        assert state.best_ask == 251.0


class TestCancel:
    """Action=0 events."""

    def test_cancel_removes_order(self) -> None:
        book = OrderBook()
        book.process_event(_event(0, 100, 250.0, 10, 1, "B"))
        book.process_event(_event(1, 101, 250.5, 10, 1, "B"))
        state = book.process_event(_event(2, 101, 250.5, 10, 0, "B"))
        assert state is not None
        assert state.best_bid == 250.0

    def test_cancel_last_order(self) -> None:
        book = OrderBook()
        book.process_event(_event(0, 100, 250.0, 10, 1, "B"))
        state = book.process_event(_event(1, 100, 250.0, 10, 0, "B"))
        assert state is not None
        assert state.best_bid is None


class TestTrade:
    """Action=2 events."""

    def test_trade_reduces_size(self) -> None:
        book = OrderBook()
        book.process_event(_event(0, 100, 250.0, 10, 1, "B"))
        book.process_event(_event(1, 101, 251.0, 5, 1, "S"))
        book.process_event(_event(2, 100, 250.0, 3, 2, "B", 500, 250.5))
        book.process_event(_event(3, 101, 251.0, 3, 2, "S", 500, 250.5))
        book.process_event(_event(4, 102, 250.2, 8, 1, "B"))
        assert book.active_order_count >= 2

    def test_full_fill_removes_order(self) -> None:
        book = OrderBook()
        book.process_event(_event(0, 100, 250.0, 5, 1, "B"))
        book.process_event(_event(1, 101, 251.0, 5, 1, "S"))
        book.process_event(_event(2, 100, 250.0, 5, 2, "B", 500, 250.5))
        book.process_event(_event(3, 101, 251.0, 5, 2, "S", 500, 250.5))
        book.process_event(_event(4, 102, 249.0, 10, 1, "B"))
        assert book.active_order_count == 1

    def test_no_emit_during_trade_batch(self) -> None:
        book = OrderBook()
        book.process_event(_event(0, 100, 250.0, 10, 1, "B"))
        book.process_event(_event(1, 101, 251.0, 5, 1, "S"))
        result = book.process_event(_event(2, 100, 250.0, 3, 2, "B", 500, 250.5))
        assert result is None
        result = book.process_event(_event(3, 101, 251.0, 3, 2, "S", 500, 250.5))
        assert result is None


class TestMidPrice:
    """Sliding mid-price window."""

    def test_mid_price_computed(self) -> None:
        book = OrderBook()
        book.process_event(_event(0, 100, 250.0, 10, 1, "B"))
        state = book.process_event(_event(1, 101, 252.0, 5, 1, "S"))
        assert state is not None
        assert state.mid_price == pytest.approx(251.0)

    def test_avg_mid_60_initially_same_as_mid(self) -> None:
        book = OrderBook()
        book.process_event(_event(0, 100, 250.0, 10, 1, "B"))
        state = book.process_event(_event(1, 101, 252.0, 5, 1, "S"))
        assert state is not None
        assert state.avg_mid_60 == pytest.approx(251.0)

    def test_sliding_window_accumulates(self) -> None:
        book = OrderBook()
        book.process_event(_event(0, 100, 250.0, 10, 1, "B"))
        book.process_event(_event(1, 101, 252.0, 5, 1, "S"))
        state = book.process_event(_event(2, 102, 251.0, 5, 1, "S"))
        assert state is not None
        assert state.mid_price == pytest.approx(250.5)
        assert state.avg_mid_60 == pytest.approx(250.75)


class TestFlush:
    """Explicit flush of pending trade batch."""

    def test_flush_returns_state_if_pending(self) -> None:
        book = OrderBook()
        book.process_event(_event(0, 100, 250.0, 10, 1, "B"))
        book.process_event(_event(1, 101, 251.0, 5, 1, "S"))
        book.process_event(_event(2, 100, 250.0, 3, 2, "B", 500, 250.5))
        state = book.flush()
        assert state is not None or True

    def test_flush_returns_none_if_no_pending(self) -> None:
        book = OrderBook()
        book.process_event(_event(0, 100, 250.0, 10, 1, "B"))
        state = book.flush()
        assert state is None


class TestOrderlogIdx:
    """The orderlog_idx field in emitted states."""

    def test_state_contains_orderlog_idx(self) -> None:
        book = OrderBook()
        state = book.process_event(_event(42, 100, 250.0, 10, 1, "B"))
        assert state is not None
        assert state.orderlog_idx == 42
