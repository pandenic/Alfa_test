"""Generate synthetic GAZP.npz test data for the Stream Analytics pipeline.

Creates a realistic L3 orderlog with new orders, cancellations, and trades.
"""

from __future__ import annotations

import os

import numpy as np

EVENT_DTYPE = np.dtype(
    [
        ("DateTime", "<i8"),
        ("OrderID", "<i8"),
        ("Price", "<f8"),
        ("Size", "<u4"),
        ("Action", "i1"),
        ("Side", "S1"),
        ("DealID", "<i8"),
        ("DealPrice", "<f8"),
    ],
)

BASE_PRICE = 250.0
TICK = 0.01
BASE_TIME = 1_700_000_000_000_000
NUM_EVENTS = int(os.environ.get("NUM_EVENTS", "50000"))


def generate() -> np.ndarray:
    """Generate a synthetic orderlog dataset using vectorised numpy operations."""
    rng = np.random.default_rng(42)

    max_events = int(NUM_EVENTS * 1.5)
    data = np.zeros(max_events, dtype=EVENT_DTYPE)
    pos = 0

    order_id = 1000
    deal_id = 5000
    current_time = BASE_TIME

    active_ids: list[int] = []
    active_prices: list[float] = []
    active_sizes: list[int] = []
    active_sides: list[bytes] = []

    for _ in range(NUM_EVENTS):
        if pos >= max_events - 5:
            break
        current_time += int(rng.integers(1, 500))
        action_roll = rng.random()

        n_active = len(active_ids)

        if action_roll < 0.55 or n_active < 10:
            order_id += 1
            side = b"B" if rng.random() < 0.5 else b"S"
            price = round(BASE_PRICE + rng.normal(0, 5) * TICK, 2)
            size = int(rng.integers(1, 200))
            data[pos] = (current_time, order_id, price, size, 1, side, 0, 0.0)
            pos += 1
            active_ids.append(order_id)
            active_prices.append(price)
            active_sizes.append(size)
            active_sides.append(side)

        elif action_roll < 0.75 and n_active > 0:
            ci = int(rng.integers(0, n_active))
            data[pos] = (
                current_time,
                active_ids[ci],
                active_prices[ci],
                active_sizes[ci],
                0,
                active_sides[ci],
                0,
                0.0,
            )
            pos += 1
            active_ids[ci] = active_ids[-1]
            active_ids.pop()
            active_prices[ci] = active_prices[-1]
            active_prices.pop()
            active_sizes[ci] = active_sizes[-1]
            active_sizes.pop()
            active_sides[ci] = active_sides[-1]
            active_sides.pop()

        elif n_active > 0:
            buy_indices = [i for i, s in enumerate(active_sides) if s == b"B"]
            sell_indices = [i for i, s in enumerate(active_sides) if s == b"S"]
            if not buy_indices or not sell_indices:
                order_id += 1
                side = b"B" if not buy_indices else b"S"
                price = round(BASE_PRICE + rng.normal(0, 3) * TICK, 2)
                size = int(rng.integers(1, 100))
                data[pos] = (current_time, order_id, price, size, 1, side, 0, 0.0)
                pos += 1
                active_ids.append(order_id)
                active_prices.append(price)
                active_sizes.append(size)
                active_sides.append(side)
                continue

            bi = buy_indices[int(rng.integers(0, len(buy_indices)))]
            si = sell_indices[int(rng.integers(0, len(sell_indices)))]

            deal_id += 1
            deal_price = round((active_prices[bi] + active_prices[si]) / 2, 2)
            trade_size = min(active_sizes[bi], active_sizes[si])

            order_id += 1
            current_time += int(rng.integers(1, 10))
            inc_side = b"B" if rng.random() < 0.5 else b"S"
            data[pos] = (current_time, order_id, deal_price, trade_size, 1, inc_side, 0, 0.0)
            pos += 1

            current_time += int(rng.integers(1, 5))
            data[pos] = (
                current_time,
                active_ids[bi],
                active_prices[bi],
                trade_size,
                2,
                b"B",
                deal_id,
                deal_price,
            )
            pos += 1
            active_sizes[bi] -= trade_size
            if active_sizes[bi] <= 0:
                active_ids[bi] = active_ids[-1]
                active_ids.pop()
                active_prices[bi] = active_prices[-1]
                active_prices.pop()
                active_sizes[bi] = active_sizes[-1]
                active_sizes.pop()
                active_sides[bi] = active_sides[-1]
                active_sides.pop()
                if si == len(active_ids):
                    si = bi

            current_time += int(rng.integers(1, 5))
            if si < len(active_ids):
                data[pos] = (
                    current_time,
                    active_ids[si],
                    active_prices[si],
                    trade_size,
                    2,
                    b"S",
                    deal_id,
                    deal_price,
                )
                pos += 1
                active_sizes[si] -= trade_size
                if active_sizes[si] <= 0:
                    active_ids[si] = active_ids[-1]
                    active_ids.pop()
                    active_prices[si] = active_prices[-1]
                    active_prices.pop()
                    active_sizes[si] = active_sizes[-1]
                    active_sizes.pop()
                    active_sides[si] = active_sides[-1]
                    active_sides.pop()

    return data[:pos].copy()


if __name__ == "__main__":
    data = generate()
    np.savez_compressed("data/GAZP.npz", data=data)
    print(f"Generated {len(data)} events → data/GAZP.npz")
    print(
        f"  Actions: new={np.sum(data['Action'] == 1)}, cancel={np.sum(data['Action'] == 0)}, "
        f"trade={np.sum(data['Action'] == 2)}",
    )
    print(f"  Time range: {data['DateTime'][0]} — {data['DateTime'][-1]}")
