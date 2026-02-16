"""Configuration for the ClickHouse writer service."""

from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Immutable configuration loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_file=".env.clickhouse-writer",
        env_file_encoding="utf-8",
    )

    kafka_bootstrap: str = Field(
        default="localhost:9092",
        validation_alias="KAFKA_BOOTSTRAP_SERVERS",
    )
    orderlog_topic: str = Field(
        default="orderlog",
        validation_alias="KAFKA_ORDERLOG_TOPIC",
    )
    orderbook_topic: str = Field(
        default="orderbook",
        validation_alias="KAFKA_ORDERBOOK_TOPIC",
    )
    consumer_group: str = Field(
        default="clickhouse-writer",
        validation_alias="KAFKA_CONSUMER_GROUP",
    )
    ch_host: str = Field(
        default="localhost",
        validation_alias="CLICKHOUSE_HOST",
    )
    ch_port: int = Field(
        default=8123,
        validation_alias="CLICKHOUSE_PORT",
    )
    batch_size: int = 5000
    flush_interval_sec: float = 2.0
    log_level: str = "INFO"


settings = Settings()
