"""Configuration for the Kafka transport service."""

from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Immutable configuration loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_file=".env.kafka-transport",
        env_file_encoding="utf-8",
    )

    kafka_bootstrap: str = Field(
        default="localhost:9092",
        validation_alias="KAFKA_BOOTSTRAP_SERVERS",
    )
    kafka_topic: str = "orderlog"
    rest_service_url: str = "http://localhost:8080"
    rest_api_prefix: str = "/api/v1"
    symbol: str = "GAZP"
    batch_ahead: int = 100000
    log_level: str = "INFO"


settings = Settings()
