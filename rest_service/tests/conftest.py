"""Shared fixtures for REST service tests."""

from __future__ import annotations

import os
import tempfile
from collections.abc import Generator
from pathlib import Path

import numpy as np
import pytest
from fastapi.testclient import TestClient

_tmpdir = tempfile.mkdtemp()
os.environ["DATA_DIR"] = _tmpdir
os.environ["STREAM_DELAY_SEC"] = "0"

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


@pytest.fixture(scope="session")
def sample_data() -> np.ndarray:
    """Create a small deterministic orderlog dataset."""
    records = [
        (1_000_000, 100, 250.50, 10, 1, b"B", 0, 0.0),
        (1_000_001, 101, 251.00, 5, 1, b"S", 0, 0.0),
        (1_000_002, 102, 250.60, 8, 1, b"B", 0, 0.0),
        (1_000_003, 100, 250.50, 3, 2, b"B", 500, 250.75),
        (1_000_004, 101, 251.00, 3, 2, b"S", 500, 250.75),
        (1_000_005, 102, 250.60, 8, 0, b"B", 0, 0.0),
        (1_000_006, 103, 250.80, 20, 1, b"B", 0, 0.0),
        (1_000_007, 104, 251.20, 15, 1, b"S", 0, 0.0),
        (1_000_008, 105, 250.90, 12, 1, b"B", 0, 0.0),
        (1_000_009, 106, 251.10, 7, 1, b"S", 0, 0.0),
    ]
    return np.array(records, dtype=EVENT_DTYPE)


@pytest.fixture(scope="session", autouse=True)
def write_sample_npz(sample_data: np.ndarray) -> Generator[None, None, None]:
    """Write a GAZP.npz to the temp data dir."""
    path = Path(_tmpdir) / "GAZP.npz"
    np.savez_compressed(str(path), data=sample_data)
    yield
    path.unlink(missing_ok=True)


@pytest.fixture
def client() -> TestClient:
    """Create a fresh FastAPI test client for each test."""
    from main import create_app

    application = create_app()
    application.state.orderlog_service._datasets.clear()
    return TestClient(application)
