"""Curate the bundled official API without exposing administrative operations."""

from importlib.resources import files
from typing import Any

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
NAMES = {op: op for op in READS | WRITES}
NAMES.update(patch_dag="set_dag_paused", post_clear_task_instances="clear_failed_task_instances")


def load_spec(version: str = "3.3.2") -> dict[str, Any]:
    """Apply safety constraints to a fresh copy of the official specification."""
    if version not in {"3.3.2", "3.4.0"}:
        raise ValueError("Unsupported Airflow version")
    spec: dict[str, Any] = yaml.safe_load(
        files("airflow_mcp").joinpath(f"spec/airflow-{version}.yaml").read_text()
    )
    for path in spec["paths"].values():
        for operation in path.values():
            if not isinstance(operation, dict):
                continue
            for parameter in operation.get("parameters", []):
                if parameter.get("name") == "limit":
                    parameter["schema"].update(minimum=1, maximum=100)
    clear = spec["components"]["schemas"]["ClearTaskInstancesBody"]
    clear["required"] = ["dag_run_id", "only_failed"]
    clear["properties"]["dag_run_id"] = {"type": "string", "minLength": 1}
    clear["properties"]["only_failed"] = {"type": "boolean", "const": True, "default": True}
    for name in ("include_future", "include_past", "only_running"):
        clear["properties"][name] = {"type": "boolean", "const": False, "default": False}
    return spec
