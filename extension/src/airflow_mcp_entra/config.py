"""Operator-owned authentication settings."""

from uuid import UUID

from pydantic import Field, FilePath, HttpUrl
from pydantic_settings import BaseSettings, SettingsConfigDict


class EntraSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="AIRFLOW_ENTRA_", extra="forbid")

    tenant_id: UUID
    audience: str = Field(min_length=1)
    mapping_file: FilePath
    required_scope: str = Field(default="mcp_access", min_length=1, pattern=r"^\S+$")
    required_role: str = Field(default="mcp.admin", min_length=1, pattern=r"^\S+$")
    # Override only for a local test identity provider. Never derive from an unverified JWT.
    jwks_url: HttpUrl | None = None
