"""Application factory and entrypoint for the REST service.

Creates the FastAPI application, configures structured logging,
attaches the shared :class:`~src.services.OrderlogService` to
``app.state``, and includes the API router.
"""

from __future__ import annotations

import logging

import structlog
from fastapi import FastAPI

from config import settings
from endpoints.endpoints import router
from services.orderlog_service import OrderlogService


def configure_logging(log_level: str) -> None:
    """Set up *structlog* with JSON rendering and log-level filtering."""
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(
            logging.getLevelNamesMapping()[log_level],
        ),
    )

def create_app() -> FastAPI:
    """Build and return a fully configured FastAPI application."""
    configure_logging(settings.log_level)

    application = FastAPI(title="Stream Analytics - REST Service")
    application.state.orderlog_service = OrderlogService(
        data_dir=settings.data_dir,
        stream_delay_sec=settings.stream_delay_sec,
    )
    application.include_router(router)
    return application

app = create_app()

