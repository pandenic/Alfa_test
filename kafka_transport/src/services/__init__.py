"""Business-logic services for the Kafka transport."""

from src.services.kafka_service import (
    create_producer,
    ensure_topic,
    get_last_idx,
    produce_record,
)
from src.services.rest_client import fetch_batch, wait_for_rest_service

__all__ = [
    "create_producer",
    "ensure_topic",
    "fetch_batch",
    "get_last_idx",
    "produce_record",
    "wait_for_rest_service",
]
