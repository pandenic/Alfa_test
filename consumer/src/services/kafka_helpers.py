"""Kafka helper functions for the consumer service."""

from __future__ import annotations

from typing import Any

import structlog
from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

logger: structlog.stdlib.BoundLogger = structlog.get_logger()


def ensure_topic(bootstrap: str, topic: str) -> None:
    """Create a Kafka topic if it does not already exist (idempotent)."""
    admin = AdminClient({"bootstrap.servers": bootstrap})
    metadata = admin.list_topics(timeout=10)
    if topic not in metadata.topics:
        logger.info("creating_topic", topic=topic)
        new_topic = NewTopic(topic, num_partitions=1, replication_factor=1)
        futures = admin.create_topics([new_topic])
        for t, f in futures.items():
            try:
                f.result()
                logger.info("topic_created", topic=t)
            except KafkaException as exc:
                logger.warning("topic_creation_failed", topic=t, error=str(exc))


def create_consumer(bootstrap: str, group: str, topic: str) -> Consumer:
    """Return a Kafka consumer subscribed to *topic*."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
            "auto.commit.interval.ms": 5000,
        }
    )
    consumer.subscribe([topic])
    return consumer


def create_producer(bootstrap: str) -> Producer:
    """Return a Kafka producer configured for batching + lz4 compression."""
    return Producer(
        {
            "bootstrap.servers": bootstrap,
            "linger.ms": 5,
            "batch.num.messages": 500,
            "compression.type": "lz4",
        }
    )


def delivery_callback(err: Any, msg: Any) -> None:
    """Log delivery errors."""
    if err is not None:
        logger.error("kafka_delivery_failed", error=str(err))
