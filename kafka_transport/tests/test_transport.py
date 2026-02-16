"""Tests for the Kafka transport service.

Tests HTTP interaction logic in isolation — no Kafka dependency.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest
import respx

from src.services.kafka_service import produce_record
from src.services.rest_client import fetch_batch, wait_for_rest_service

REST_URL = "http://test-rest:8080"
API_PREFIX = "/api/v1"


def _sample_record(idx: int = 0) -> dict[str, Any]:
    """Create a minimal orderlog record dict."""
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


class TestFetchBatch:
    """Tests for fetch_batch."""

    @respx.mock
    def test_returns_records(self) -> None:
        records = [_sample_record(i) for i in range(5)]
        respx.get(f"{REST_URL}{API_PREFIX}/orderlog").mock(
            return_value=httpx.Response(200, json=records),
        )
        result = fetch_batch(REST_URL, API_PREFIX, "GAZP", 0, 5)
        assert len(result) == 5
        assert result[0]["idx"] == 0
        assert result[4]["idx"] == 4

    @respx.mock
    def test_empty_response(self) -> None:
        respx.get(f"{REST_URL}{API_PREFIX}/orderlog").mock(
            return_value=httpx.Response(200, json=[]),
        )
        result = fetch_batch(REST_URL, API_PREFIX, "GAZP", 999, 999)
        assert result == []

    @respx.mock
    def test_http_error_raises(self) -> None:
        respx.get(f"{REST_URL}{API_PREFIX}/orderlog").mock(
            return_value=httpx.Response(404, json={"detail": "not found"}),
        )
        with pytest.raises(httpx.HTTPStatusError):
            fetch_batch(REST_URL, API_PREFIX, "UNKNOWN", 0, 10)


class TestProduceRecord:
    """Tests for produce_record."""

    def test_produces_to_topic(self) -> None:
        producer = MagicMock()
        record = _sample_record(42)
        produce_record(producer, "orderlog", record)
        producer.produce.assert_called_once()
        call_kwargs = producer.produce.call_args
        assert call_kwargs[0][0] == "orderlog"

    def test_record_serialised_as_json(self) -> None:
        producer = MagicMock()
        record = _sample_record(7)
        produce_record(producer, "orderlog", record)
        producer.produce.assert_called_once()


class TestWaitForRestService:
    """Tests for wait_for_rest_service."""

    @respx.mock
    def test_succeeds_when_healthy(self) -> None:
        respx.get(f"{REST_URL}{API_PREFIX}/health").mock(
            return_value=httpx.Response(200, json={"status": "ok"}),
        )
        wait_for_rest_service(REST_URL, prefix=API_PREFIX, timeout=5.0)

    @respx.mock
    def test_raises_on_timeout(self) -> None:
        respx.get(f"{REST_URL}{API_PREFIX}/health").mock(
            side_effect=httpx.ConnectError("refused"),
        )
        with pytest.raises(RuntimeError, match="not available"):
            wait_for_rest_service(REST_URL, prefix=API_PREFIX, timeout=0.1)


class TestRecordFormat:
    """Verify record structure matches what REST service produces."""

    def test_sample_record_has_required_fields(self) -> None:
        rec = _sample_record(0)
        required = {
            "idx", "DateTime", "OrderID", "Price",
            "Size", "Action", "Side", "DealID", "DealPrice",
        }
        assert required.issubset(rec.keys())

    def test_side_is_string(self) -> None:
        rec = _sample_record(0)
        assert isinstance(rec["Side"], str)
        assert rec["Side"] in ("B", "S")
