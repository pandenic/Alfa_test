"""Tests for the REST service API endpoints."""

from __future__ import annotations

from fastapi.testclient import TestClient

PREFIX = "/api/v1"


class TestHealth:
    """GET /api/v1/health."""

    def test_health_returns_ok(self, client: TestClient) -> None:
        resp = client.get(f"{PREFIX}/health")
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "ok"

    def test_health_shows_active_streams(self, client: TestClient) -> None:
        resp = client.get(f"{PREFIX}/health")
        body = resp.json()
        assert "active_streams" in body


class TestOrderlog:
    """GET /api/v1/orderlog."""

    def test_missing_symbol_returns_400(self, client: TestClient) -> None:
        resp = client.get(f"{PREFIX}/orderlog")
        assert resp.status_code == 400

    def test_unknown_symbol_returns_404(self, client: TestClient) -> None:
        resp = client.get(f"{PREFIX}/orderlog", params={"symbol": "UNKNOWN"})
        assert resp.status_code == 404

    def test_full_range(self, client: TestClient) -> None:
        resp = client.get(f"{PREFIX}/orderlog", params={"symbol": "GAZP"})
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 10

    def test_from_to_slice(self, client: TestClient) -> None:
        resp = client.get(
            f"{PREFIX}/orderlog", params={"symbol": "GAZP", "from": 2, "to": 5},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 3
        assert data[0]["idx"] == 2
        assert data[-1]["idx"] == 4

    def test_from_only(self, client: TestClient) -> None:
        resp = client.get(
            f"{PREFIX}/orderlog", params={"symbol": "GAZP", "from": 8},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 2

    def test_to_only(self, client: TestClient) -> None:
        resp = client.get(
            f"{PREFIX}/orderlog", params={"symbol": "GAZP", "to": 3},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 3

    def test_record_fields(self, client: TestClient) -> None:
        resp = client.get(
            f"{PREFIX}/orderlog", params={"symbol": "GAZP", "from": 0, "to": 1},
        )
        assert resp.status_code == 200
        rec = resp.json()[0]
        expected_fields = (
            "DateTime", "OrderID", "Price", "Size",
            "Action", "Side", "DealID", "DealPrice", "idx",
        )
        for field in expected_fields:
            assert field in rec


class TestOnline:
    """GET /api/v1/online."""

    def test_missing_symbol_returns_400(self, client: TestClient) -> None:
        resp = client.get(f"{PREFIX}/online")
        assert resp.status_code == 400

    def test_unknown_symbol_returns_404(self, client: TestClient) -> None:
        resp = client.get(f"{PREFIX}/online", params={"symbol": "UNKNOWN"})
        assert resp.status_code == 404

    def test_streaming_returns_ndjson(self, client: TestClient) -> None:
        import json

        resp = client.get(
            f"{PREFIX}/online",
            params={"symbol": "GAZP", "from": 0, "limit": 5},
        )
        assert resp.status_code == 200
        assert resp.headers["content-type"] == "application/x-ndjson"
        lines = [json.loads(line) for line in resp.text.strip().split("\n") if line.strip()]
        assert len(lines) == 5
        assert lines[0]["idx"] == 0
        assert lines[-1]["idx"] == 4

    def test_streaming_from_position(self, client: TestClient) -> None:
        import json

        resp = client.get(
            f"{PREFIX}/online",
            params={"symbol": "GAZP", "from": 5, "limit": 3},
        )
        assert resp.status_code == 200
        lines = [json.loads(line) for line in resp.text.strip().split("\n") if line.strip()]
        assert len(lines) == 3
        assert lines[0]["idx"] == 5

    def test_streaming_all_records(self, client: TestClient) -> None:
        import json

        resp = client.get(
            f"{PREFIX}/online",
            params={"symbol": "GAZP", "from": 0, "limit": 100},
        )
        lines = [json.loads(line) for line in resp.text.strip().split("\n") if line.strip()]
        assert len(lines) == 10
