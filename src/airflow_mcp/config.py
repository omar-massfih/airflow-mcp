"""Configuration for one Airflow deployment."""

from pydantic import AnyHttpUrl, Field
from pydantic_settings import BaseSettings, SettingsConfigDict

# Default allowlist of exact OpenAPI operation IDs.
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
        "trigger_dag_run",
        "patch_dag",
        "post_clear_task_instances",
    }
)
DEFAULT_SPEC_URL = (
    "https://raw.githubusercontent.com/apache/airflow/3.3.2/"
    "airflow-core/src/airflow/api_fastapi/core_api/openapi/v2-rest-api-generated.yaml"
)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="AIRFLOW_MCP_", extra="forbid")

    airflow_url: AnyHttpUrl
    spec_url: AnyHttpUrl = AnyHttpUrl(DEFAULT_SPEC_URL)
    operations: frozenset[str] = DEFAULT_OPERATIONS
    timeout_seconds: float = Field(default=30, gt=0, le=300)
    host: str = "0.0.0.0"
    port: int = Field(default=8000, ge=1, le=65535)
