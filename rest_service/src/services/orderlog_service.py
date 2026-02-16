"""Business logic for L3 orderlog data access.

Encapsulates dataset loading, record serialisation, streaming,
and health-state tracking.  The class is designed to be instantiated
once and attached to ``app.state`` so that FastAPI endpoints can
access it via dependency injection.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncGenerator, Callable
from pathlib import Path
from typing import Any

import numpy as np
import structlog

from exception import DatasetNotFoundError

logger: structlog.stdlib.BoundLogger = structlog.get_logger()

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


class OrderlogService:
    """Service layer for orderlog data operations.

    Parameters
    ----------
    data_dir:
        Filesystem path containing ``<SYMBOL>.npz`` files.
    stream_delay_sec:
        Artificial delay inserted between streamed records
        (set to ``0`` in tests).
    """

    def __init__(self, data_dir: str, stream_delay_sec: float) -> None:
        self._data_dir = Path(data_dir)
        self._stream_delay_sec = stream_delay_sec
        self._datasets: dict[str, np.ndarray] = {}
        self._last_online_event_time: float | None = None
        self._active_streams: int = 0

    def load_dataset(self, symbol: str) -> np.ndarray:
        """Load an ``.npz`` dataset from disk (cached in memory).

        Raises :exc:`FileNotFoundError` when the file is absent.
        """
        if symbol in self._datasets:
            return self._datasets[symbol]

        path = self._data_dir / f"{symbol}.npz"
        if not path.exists():
            raise DatasetNotFoundError(path)

        npz = np.load(str(path), allow_pickle=False)
        key = next(iter(npz.files))
        data = npz[key]
        if data.dtype != EVENT_DTYPE:
            data = data.view(EVENT_DTYPE)
        self._datasets[symbol] = data
        logger.info("dataset_loaded", symbol=symbol, records=len(data))
        return data

    @staticmethod
    def record_to_dict(rec: np.void, idx: int) -> dict[str, Any]:
        """Convert a single numpy record to a JSON-serialisable dict."""
        result = {"idx": idx}
        for field_name in rec.dtype.names:
            value = rec[field_name]
            if field_name == "Side":
                result[field_name] = value.decode("ascii") if value else ""
            else:
                result[field_name] = value.item()
        return result

    def get_records(
        self,
        symbol: str,
        from_pos: int | None,
        to_pos: int | None,
    ) -> list[dict[str, Any]]:
        """Return a slice of orderlog records as dicts.

        Raises :exc:`FileNotFoundError` if the symbol is unknown.
        """
        data = self.load_dataset(symbol)
        start = from_pos if from_pos is not None else 0
        end = to_pos if to_pos is not None else len(data)
        start = max(0, min(start, len(data)))
        end = max(start, min(end, len(data)))

        records = [self.record_to_dict(data[i], i) for i in range(start, end)]
        logger.info(
            "orderlog_query", symbol=symbol, start=start, end=end, count=len(records),
        )
        return records

    async def stream_records(
        self,
        symbol: str,
        from_pos: int | None,
        limit: int | None,
        is_disconnected: Callable[[], Any],
    ) -> AsyncGenerator[str, None]:
        """Yield NDJSON lines for the online streaming endpoint.

        Parameters
        ----------
        is_disconnected:
            Async callable that returns ``True`` when the client drops.
        """
        data = self.load_dataset(symbol)
        start = from_pos if from_pos is not None else 0
        start = max(0, min(start, len(data)))

        logger.info("online_stream_start", symbol=symbol, from_pos=start, limit=limit)
        self._active_streams += 1
        sent = 0
        try:
            for i in range(start, len(data)):
                if await is_disconnected():
                    logger.info(
                        "online_stream_client_disconnected",
                        symbol=symbol,
                        position=i,
                    )
                    return
                rec = self.record_to_dict(data[i], i)
                self._last_online_event_time = time.time()
                yield json.dumps(rec) + "\n"
                sent += 1
                if limit is not None and sent >= limit:
                    return
                if self._stream_delay_sec > 0:
                    await asyncio.sleep(self._stream_delay_sec)
            logger.info(
                "online_stream_data_exhausted", symbol=symbol, total=len(data),
            )
            if limit is None:
                while not await is_disconnected():
                    await asyncio.sleep(1.0)
        finally:
            self._active_streams -= 1

    def get_health_info(self) -> dict[str, Any]:
        """Return a dict suitable for the ``/health`` endpoint."""
        status: dict[str, Any] = {
            "status": "ok",
            "active_streams": self._active_streams,
            "loaded_symbols": list(self._datasets.keys()),
        }
        if self._last_online_event_time is not None:
            status["last_event_sent_at"] = self._last_online_event_time
        return status
