"""Curate the official API without exposing administrative operations."""

from typing import Any

import httpx2
import yaml

# Exact operation IDs; newly added upstream endpoints remain inaccessible.
READS = frozenset(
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
WRITES = frozenset({"trigger_dag_run", "patch_dag", "post_clear_task_instances"})
OPERATIONS = READS | WRITES
NAMES = {
    "patch_dag": "set_dag_paused",
    "post_clear_task_instances": "clear_failed_task_instances",
}
SPEC_URL = (
    "https://raw.githubusercontent.com/apache/airflow/3.3.2/"
    "airflow-core/src/airflow/api_fastapi/core_api/openapi/v2-rest-api-generated.yaml"
)


def load_spec(timeout: float) -> dict[str, Any]:
    """Download the pinned OpenAPI spec and apply tool input constraints."""
    response = httpx2.get(SPEC_URL, timeout=timeout, verify=True, follow_redirects=False)
    response.raise_for_status()
    spec = yaml.safe_load(response.content)
    if not isinstance(spec, dict) or not isinstance(spec.get("paths"), dict):
        raise ValueError("Invalid Airflow OpenAPI document: expected a paths mapping")

    found: set[str] = set()
    for path in spec["paths"].values():
        if not isinstance(path, dict):
            raise ValueError("Invalid Airflow OpenAPI path item")
        for method, operation in path.items():
            if method not in {"get", "put", "post", "delete", "options", "head", "patch", "trace"}:
                continue
            if not isinstance(operation, dict):
                raise ValueError("Invalid Airflow OpenAPI operation")
            operation_id = operation.get("operationId")
            if not isinstance(operation_id, str) or operation_id not in OPERATIONS:
                continue
            if operation_id in found:
                raise ValueError(f"Duplicate Airflow operation: {operation_id}")
            found.add(operation_id)
            for parameter in operation.get("parameters", []):
                if parameter.get("name") == "limit":
                    parameter["schema"].update(minimum=1, maximum=100)

    if missing := OPERATIONS - found:
        raise ValueError(f"Missing Airflow operations: {', '.join(sorted(missing))}")
    clear = spec["components"]["schemas"]["ClearTaskInstancesBody"]
    clear["required"] = ["dag_run_id", "only_failed"]
    clear["properties"]["dag_run_id"] = {"type": "string", "minLength": 1}
    clear["properties"]["only_failed"] = {"type": "boolean", "const": True, "default": True}
    for name in ("include_future", "include_past", "only_running"):
        clear["properties"][name] = {"type": "boolean", "const": False, "default": False}
    return spec
