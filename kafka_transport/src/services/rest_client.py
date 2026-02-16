"""HTTP client helpers for communicating with the REST service."""

from __future__ import annotations

import time
from typing import Any

import httpx
import structlog

logger: structlog.stdlib.BoundLogger = structlog.get_logger()


def wait_for_rest_service(
    url: str,
    prefix: str = "",
    timeout: float = 120.0,
) -> None:
    """Block until the REST service health endpoint responds (up to *timeout* seconds)."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            resp = httpx.get(f"{url}{prefix}/health", timeout=5.0)
            if resp.status_code == 200:
                logger.info("rest_service_ready", url=url)
                return
        except httpx.ConnectError:
            pass
        time.sleep(2.0)
    msg = f"REST service at {url} not available after {timeout}s"
    raise RuntimeError(msg)


def fetch_batch(
    url: str,
    prefix: str,
    symbol: str,
    from_pos: int,
    to_pos: int,
) -> list[dict[str, Any]]:
    """Fetch a slice of orderlog records via ``GET /orderlog``."""
    resp = httpx.get(
        f"{url}{prefix}/orderlog",
        params={"symbol": symbol, "from": from_pos, "to": to_pos},
        timeout=60.0,
    )
    resp.raise_for_status()
    records: list[dict[str, Any]] = resp.json()
    return records
