"""Configuration for one Airflow deployment."""

from pydantic import AnyHttpUrl, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="AIRFLOW_MCP_", extra="forbid")

    airflow_url: AnyHttpUrl
    timeout_seconds: float = Field(default=30, gt=0, le=300)
    host: str = "0.0.0.0"
    port: int = Field(default=8000, ge=1, le=65535)
