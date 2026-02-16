"""FastAPI dependency providers."""

from __future__ import annotations

from fastapi import Request

from services.orderlog_service import OrderlogService


def get_orderlog_service(request: Request) -> OrderlogService:
    """Retrieve the shared :class:`OrderlogService` from app state."""
    return request.app.state.orderlog_service
