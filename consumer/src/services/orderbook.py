"""In-memory order book built from L3 orderlog events.

Maintains a dictionary of active orders keyed by OrderID.
Computes best bid / best ask from the current state.

Trade-batch logic
-----------------
Events with Action=2 (trade) arrive in groups.  While inside a batch
the book may be crossed (best_bid >= best_ask).  We only emit an
update *after* the batch ends (i.e. the next non-trade event arrives,
or we explicitly flush).
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Any


@dataclass(slots=True)
class Order:
    """Single active order in the book."""

    order_id: int
    price: float
    size: int
    side: str


@dataclass
class OrderBookState:
    """Snapshot of computed book metrics."""

    best_bid: float | None = None
    best_ask: float | None = None
    mid_price: float | None = None
    avg_mid_60: float | None = None
    orderlog_idx: int = 0


class OrderBook:
    """Incrementally updated L3 order book with sliding mid-price."""

    MID_WINDOW: int = 60

    def __init__(self) -> None:
        self._orders: dict[int, Order] = {}
        self._in_trade_batch: bool = False
        self._best_bid: float | None = None
        self._best_ask: float | None = None
        self._mid_prices: deque[float] = deque(maxlen=self.MID_WINDOW)
        self._last_orderlog_idx: int = 0

    def process_event(self, event: dict[str, Any]) -> OrderBookState | None:
        """Process a single orderlog event.

        Returns an :class:`OrderBookState` when the book is in a valid
        (non-crossed) state and the best prices have changed, or ``None``
        if no update should be emitted yet.
        """
        action: int = event["Action"]
        order_id: int = event["OrderID"]
        self._last_orderlog_idx = event.get("idx", self._last_orderlog_idx)

        if action == 1:
            result = self._flush_trade_batch()
            self._add_order(order_id, event["Price"], event["Size"], event["Side"])
            if result is not None:
                return result
            return self._maybe_emit()

        if action == 0:
            result = self._flush_trade_batch()
            self._remove_order(order_id)
            if result is not None:
                return result
            return self._maybe_emit()

        if action == 2:
            self._in_trade_batch = True
            trade_size: int = event["Size"]
            self._handle_trade(order_id, trade_size)
            return None

        return None

    def flush(self) -> OrderBookState | None:
        """Force-flush any pending trade batch."""
        return self._flush_trade_batch()

    @property
    def active_order_count(self) -> int:
        return len(self._orders)

    def _add_order(self, order_id: int, price: float, size: int, side: str) -> None:
        self._orders[order_id] = Order(
            order_id=order_id,
            price=price,
            size=size,
            side=side,
        )

    def _remove_order(self, order_id: int) -> None:
        self._orders.pop(order_id, None)

    def _handle_trade(self, order_id: int, trade_size: int) -> None:
        order = self._orders.get(order_id)
        if order is None:
            return
        order.size -= trade_size
        if order.size <= 0:
            self._orders.pop(order_id, None)

    def _flush_trade_batch(self) -> OrderBookState | None:
        """If inside a trade batch, end it and emit an update if prices changed."""
        if not self._in_trade_batch:
            return None
        self._in_trade_batch = False
        return self._maybe_emit()

    def _maybe_emit(self) -> OrderBookState | None:
        """Recompute best prices and emit if they changed."""
        new_bid = self._compute_best_bid()
        new_ask = self._compute_best_ask()

        if new_bid == self._best_bid and new_ask == self._best_ask:
            return None

        self._best_bid = new_bid
        self._best_ask = new_ask

        mid: float | None = None
        if new_bid is not None and new_ask is not None:
            mid = (new_bid + new_ask) / 2.0
            self._mid_prices.append(mid)

        avg_mid: float | None = None
        if self._mid_prices:
            avg_mid = sum(self._mid_prices) / len(self._mid_prices)

        return OrderBookState(
            best_bid=new_bid,
            best_ask=new_ask,
            mid_price=mid,
            avg_mid_60=avg_mid,
            orderlog_idx=self._last_orderlog_idx,
        )

    def _compute_best_bid(self) -> float | None:
        bids = [o.price for o in self._orders.values() if o.side == "B"]
        return max(bids) if bids else None

    def _compute_best_ask(self) -> float | None:
        asks = [o.price for o in self._orders.values() if o.side == "S"]
        return min(asks) if asks else None
