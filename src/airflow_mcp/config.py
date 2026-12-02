"""Configuration for one Airflow deployment."""

from pathlib import Path
from typing import Annotated
from uuid import UUID

from pydantic import AnyHttpUrl, Field, SecretStr, UrlConstraints, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# Default allowlist of read-only OpenAPI operation IDs.
DEFAULT_OPERATIONS = frozenset(
    {
        "get_dags",
        "get_dag",
        "get_dag_details",
        "get_dag_runs",
        "get_dag_run",
        "get_tasks",
        "get_task",
        "get_task_instances",
        "get_task_instance",
        "get_mapped_task_instances",
        "get_mapped_task_instance",
        "get_log",
        "get_import_errors",
        "get_import_error",
        "get_health",
        "get_version",
    }
)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="AIRFLOW_MCP_", extra="forbid")

    airflow_url: Annotated[AnyHttpUrl, UrlConstraints(allowed_schemes=["https"])]
    operations: frozenset[str] = DEFAULT_OPERATIONS
    timeout_seconds: float = Field(default=30, gt=0, le=300)
    host: str = "0.0.0.0"
    port: int = Field(default=8000, ge=1, le=65535)

    airflow_ca_file: Path | None = None
    oauth_url: Annotated[AnyHttpUrl, UrlConstraints(allowed_schemes=["https"])] | None = None
    tenant_id: UUID | None = None
    client_id: UUID | None = None
    client_secret: SecretStr | None = None
    upstream_scope: str | None = None
    airflow_scope: str | None = None

    @model_validator(mode="after")
    def validate_oauth(self) -> "Settings":
        values = (
            self.oauth_url,
            self.tenant_id,
            self.client_id,
            self.client_secret,
            self.upstream_scope,
            self.airflow_scope,
        )
        if any(value is not None for value in values) and not all(values):
            raise ValueError("Configure all Entra OAuth settings together")
        return self
