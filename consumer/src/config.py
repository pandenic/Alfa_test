"""Configuration for the stream processor (consumer) service."""

from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Immutable configuration loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_file=".env.consumer",
        env_file_encoding="utf-8",
    )

    kafka_bootstrap: str = Field(
        default="localhost:9092",
        validation_alias="KAFKA_BOOTSTRAP_SERVERS",
    )
    input_topic: str = Field(
        default="orderlog",
        validation_alias="KAFKA_INPUT_TOPIC",
    )
    output_topic: str = Field(
        default="orderbook",
        validation_alias="KAFKA_OUTPUT_TOPIC",
    )
    consumer_group: str = Field(
        default="stream-consumer",
        validation_alias="KAFKA_CONSUMER_GROUP",
    )
    log_level: str = "INFO"


settings = Settings()
