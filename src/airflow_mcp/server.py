"""Generate a deliberately limited Airflow MCP interface."""

from collections.abc import AsyncIterator

import httpx2
import yaml
from fastmcp import FastMCP
from fastmcp.server.lifespan import lifespan
from fastmcp.server.providers.openapi import (
    MCPType,
    OpenAPIResource,
    OpenAPIResourceTemplate,
    OpenAPITool,
)
from fastmcp.utilities.openapi import HTTPRoute
from mcp.types import ToolAnnotations
from starlette.requests import Request
from starlette.responses import JSONResponse

from airflow_mcp.auth import AirflowAuth
from airflow_mcp.config import Settings
from airflow_mcp.http import check_airflow_response, validate_airflow_request

# Exact operation IDs; newly added upstream endpoints remain inaccessible.
OPERATIONS = frozenset(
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
NAMES = {
    "patch_dag": "set_dag_paused",
    "post_clear_task_instances": "clear_failed_task_instances",
}
SPEC_URL = (
    "https://raw.githubusercontent.com/apache/airflow/3.3.2/"
    "airflow-core/src/airflow/api_fastapi/core_api/openapi/v2-rest-api-generated.yaml"
)


def customize_tool(
    route: HTTPRoute,
    component: OpenAPITool | OpenAPIResource | OpenAPIResourceTemplate,
) -> None:
    """Advertise Airflow-specific constraints and annotations on generated tools."""
    if isinstance(component, OpenAPITool):
        properties = component.parameters["properties"]
        if "limit" in properties:
            properties["limit"].update(minimum=1, maximum=100)
        if route.operation_id == "post_clear_task_instances":
            component.parameters["required"] = list(
                dict.fromkeys([*component.parameters["required"], "dag_run_id", "only_failed"])
            )
            properties["dag_run_id"] = {"type": "string", "minLength": 1}
            properties["only_failed"] = {"type": "boolean", "const": True, "default": True}
            for name in ("include_future", "include_past", "only_running"):
                properties[name] = {"type": "boolean", "const": False, "default": False}

        read = route.method.upper() == "GET"
        component.annotations = ToolAnnotations.model_validate(
            {
                "readOnlyHint": read,
                "destructiveHint": not read,
                "idempotentHint": read or route.operation_id == "patch_dag",
                "openWorldHint": True,
            }
        )


def create_server(
    settings: Settings,
    *,
    transport: httpx2.AsyncBaseTransport | None = None,
) -> FastMCP:
    """Build the generated interface, with client lifetime owned by the server."""
    response = httpx2.get(SPEC_URL, timeout=settings.timeout_seconds, verify=True)
    response.raise_for_status()
    spec = yaml.safe_load(response.content)
    if not isinstance(spec, dict):
        raise ValueError("Invalid Airflow OpenAPI document: expected a mapping")
    client = httpx2.AsyncClient(
        base_url=str(settings.airflow_url),
        timeout=settings.timeout_seconds,
        auth=AirflowAuth(),
        event_hooks={"request": [validate_airflow_request], "response": [check_airflow_response]},
        transport=transport,
        follow_redirects=False,
        trust_env=False,
    )

    @lifespan
    async def client_lifespan(server: FastMCP) -> AsyncIterator[dict[str, object]]:
        async with client:
            yield {}

    mapped: set[str] = set()
    duplicates: set[str] = set()

    def map_route(route: HTTPRoute, _: MCPType) -> MCPType:
        operation_id = route.operation_id
        if operation_id is not None and operation_id in OPERATIONS:
            if operation_id in mapped:
                duplicates.add(operation_id)
                return MCPType.EXCLUDE
            mapped.add(operation_id)
            return MCPType.TOOL
        return MCPType.EXCLUDE

    server = FastMCP.from_openapi(
        openapi_spec=spec,
        client=client,
        name="Airflow",
        route_map_fn=map_route,
        mcp_names=NAMES,
        mcp_component_fn=customize_tool,
        forward_client_headers=False,
        lifespan=client_lifespan,
        strict_input_validation=True,
        tasks=False,
    )

    if duplicates:
        raise ValueError(f"Duplicate Airflow operations: {', '.join(sorted(duplicates))}")
    if missing := OPERATIONS - mapped:
        raise ValueError(f"FastMCP could not map Airflow operations: {', '.join(sorted(missing))}")

    @server.custom_route("/healthz", methods=["GET"])
    async def health(request: Request) -> JSONResponse:
        return JSONResponse({"status": "ok"})

    return server


def main() -> None:
    """Serve stateless Streamable HTTP with caller-provided Airflow tokens."""
    import uvicorn
    from starlette.middleware import Middleware

    from airflow_mcp.http import RequireBearer

    settings = Settings()
    app = create_server(settings).http_app(
        path="/mcp",
        stateless_http=True,
        middleware=[Middleware(RequireBearer)],
    )
    uvicorn.run(app, host=settings.host, port=settings.port)
