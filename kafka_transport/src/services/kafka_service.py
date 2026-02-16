"""Kafka-related helpers: topic management, producer, record publishing."""

from __future__ import annotations

import json
import time
from typing import Any

import structlog
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

logger: structlog.stdlib.BoundLogger = structlog.get_logger()


def ensure_topic(bootstrap: str, topic: str) -> None:
    """Create the Kafka topic if it does not already exist (idempotent)."""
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


def get_last_idx(bootstrap: str, topic: str) -> int | None:
    """Return the ``idx`` field of the last message in *topic*, or ``None``."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"kafka-transport-probe-{int(time.time())}",
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,
        },
    )
    try:
        tp = TopicPartition(topic, 0)
        low, high = consumer.get_watermark_offsets(tp, timeout=10)
        if high <= low:
            return None

        tp.offset = high - 1
        consumer.assign([tp])
        msg = consumer.poll(timeout=10.0)
        if msg is None or msg.error():
            return None

        data: dict[str, Any] = json.loads(msg.value().decode("utf-8"))
        return int(data.get("idx", 0))
    except Exception as exc:
        logger.warning("probe_failed", error=str(exc))
        return None
    finally:
        consumer.close()


def create_producer(bootstrap: str) -> Producer:
    """Return a pre-configured Kafka producer (batching + lz4)."""
    return Producer(
        {
            "bootstrap.servers": bootstrap,
            "linger.ms": 5,
            "batch.num.messages": 1000,
            "compression.type": "lz4",
            "queue.buffering.max.messages": 500000,
        },
    )


def _delivery_callback(err: Any, msg: Any) -> None:
    if err is not None:
        logger.error("kafka_delivery_failed", error=str(err))


def produce_record(
    producer: Producer,
    topic: str,
    record: dict[str, Any],
) -> None:
    """Serialise *record* as JSON and send it to the Kafka *topic*."""
    side = record.get("Side", "")
    key = side.encode("utf-8") if isinstance(side, str) else b""
    producer.produce(
        topic,
        key=key,
        value=json.dumps(record).encode("utf-8"),
        callback=_delivery_callback,
    )
