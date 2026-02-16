"""Application settings loaded from environment variables."""

from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Immutable application configuration."""

    data_dir: str = "data"
    log_level: str = "INFO"
    host: str = "0.0.0.0"
    port: int = "8080"
    stream_delay_sec: float = "0.0001"

    model_config = SettingsConfigDict(
        env_file=".env.rest-service",
        env_file_encoding="utf-8",
    )

settings = Settings()
