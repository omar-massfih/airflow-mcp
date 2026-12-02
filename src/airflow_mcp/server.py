"""Generate a deliberately limited Airflow MCP interface."""

import json
import re
import ssl
from collections import Counter
from collections.abc import AsyncIterator

import httpx2
import uvicorn
import yaml
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.lifespan import lifespan
from fastmcp.server.providers.openapi import (
    MCPType,
    OpenAPIResource,
    OpenAPIResourceTemplate,
    OpenAPITool,
)
from fastmcp.utilities.openapi import HTTPRoute
from mcp.types import ToolAnnotations
from starlette.middleware import Middleware
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from airflow_mcp.auth import AirflowAuth, DelegatedAirflowAuth, entra_proxy
from airflow_mcp.config import Settings


class RequireBearer(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        if request.url.path.rstrip("/") == "/mcp":
            scheme, _, token = request.headers.get("authorization", "").partition(" ")
            if scheme.lower() != "bearer" or not token.strip():
                return JSONResponse(
                    {"detail": "Bearer credentials required"},
                    status_code=401,
                    headers={"WWW-Authenticate": "Bearer"},
                )
        return await call_next(request)


async def validate_airflow_request(request: httpx2.Request) -> None:
    """Enforce list and clear limits before sending a request to Airflow."""
    limit = request.url.params.get("limit")
    if limit is not None:
        try:
            page_size = int(limit)
        except ValueError as exc:
            raise ToolError("List limit must be an integer between 1 and 100") from exc
        if not 1 <= page_size <= 100:
            raise ToolError("List limit must be an integer between 1 and 100")
    if request.url.path.endswith("/clearTaskInstances"):
        body = json.loads(request.content)
        run = body.get("dag_run_id")
        if not isinstance(run, str) or not run.strip() or run == "~":
            raise ToolError("A specific dag_run_id is required")
        if body.get("only_failed") is not True:
            raise ToolError("Clearing requires only_failed=true")
        if any(
            body.get(key, False) is not False
            for key in ("include_past", "include_future", "only_running")
        ):
            raise ToolError("Clearing may only target failed tasks in the specified run")


async def check_airflow_response(response: httpx2.Response) -> None:
    """Report upstream failures with their status and without their body."""
    if not response.is_success:
        raise ToolError(f"Airflow API rejected the request (HTTP {response.status_code})")


def customize_tool(
    route: HTTPRoute,
    component: OpenAPITool | OpenAPIResource | OpenAPIResourceTemplate,
) -> None:
    """Advertise Airflow-specific constraints and annotations on generated tools."""
    if not isinstance(component, OpenAPITool):
        return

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
    component.annotations = ToolAnnotations(
        readOnlyHint=read,
        destructiveHint=not read,
        idempotentHint=read or route.operation_id == "patch_dag",
        openWorldHint=True,
    )


def airflow_tls(settings: Settings) -> ssl.SSLContext | bool:
    if settings.airflow_ca_file is None:
        return True
    context = ssl.create_default_context()
    context.load_verify_locations(cafile=str(settings.airflow_ca_file))
    return context


def download_spec(settings: Settings) -> dict[str, object]:
    """Download the official OpenAPI spec for the deployed Airflow release."""
    airflow_url = str(settings.airflow_url).rstrip("/")
    response = httpx2.get(
        f"{airflow_url}/api/v2/version",
        timeout=settings.timeout_seconds,
        verify=airflow_tls(settings),
        trust_env=False,
    )
    response.raise_for_status()
    try:
        payload = response.json()
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError("Airflow /api/v2/version returned invalid JSON") from exc
    version = payload.get("version") if isinstance(payload, dict) else None
    if not isinstance(version, str) or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise ValueError("Airflow version endpoint must return a release version (X.Y.Z)")

    spec_url = (
        f"https://raw.githubusercontent.com/apache/airflow/{version}/"
        "airflow-core/src/airflow/api_fastapi/core_api/openapi/v2-rest-api-generated.yaml"
    )
    response = httpx2.get(spec_url, timeout=settings.timeout_seconds, verify=True)
    response.raise_for_status()
    spec = yaml.safe_load(response.content)
    if not isinstance(spec, dict):
        raise ValueError("Invalid Airflow OpenAPI document: expected a mapping")
    return spec


def create_server(
    settings: Settings,
    *,
    transport: httpx2.AsyncBaseTransport | None = None,
) -> FastMCP:
    """Build the generated interface, with client lifetime owned by the server."""
    spec = download_spec(settings)
    verify = airflow_tls(settings)
    proxy = entra_proxy(settings) if settings.oauth_url else None
    client = httpx2.AsyncClient(
        base_url=str(settings.airflow_url),
        timeout=settings.timeout_seconds,
        auth=DelegatedAirflowAuth(settings, proxy, verify) if proxy else AirflowAuth(),
        verify=verify,
        event_hooks={"request": [validate_airflow_request], "response": [check_airflow_response]},
        transport=transport,
        follow_redirects=False,
        trust_env=False,
    )

    @lifespan
    async def client_lifespan(server: FastMCP) -> AsyncIterator[dict[str, object]]:
        try:
            async with client:
                yield {}
        finally:
            if proxy:
                await proxy.close_obo_credentials()

    operation_counts: Counter[str] = Counter()

    def map_route(route: HTTPRoute, _: MCPType) -> MCPType:
        operation_id = route.operation_id
        if operation_id is None or operation_id not in settings.operations:
            return MCPType.EXCLUDE
        if proxy and route.method.upper() != "GET":
            return MCPType.EXCLUDE
        operation_counts[operation_id] += 1
        return MCPType.TOOL if operation_counts[operation_id] == 1 else MCPType.EXCLUDE

    server = FastMCP.from_openapi(
        openapi_spec=spec,
        client=client,
        name="Airflow",
        auth=proxy,
        route_map_fn=map_route,
        mcp_component_fn=customize_tool,
        forward_client_headers=False,
        lifespan=client_lifespan,
        strict_input_validation=True,
        tasks=False,
    )

    if duplicates := [operation for operation, count in operation_counts.items() if count > 1]:
        raise ValueError(f"Duplicate Airflow operations: {', '.join(sorted(duplicates))}")
    if missing := settings.operations - operation_counts.keys():
        raise ValueError(f"FastMCP could not map Airflow operations: {', '.join(sorted(missing))}")

    @server.custom_route("/healthz", methods=["GET"])
    async def health(request: Request) -> JSONResponse:
        return JSONResponse({"status": "ok"})

    return server


def main() -> None:
    """Serve stateless Streamable HTTP with caller-provided Airflow tokens."""
    settings = Settings()
    app = create_server(settings).http_app(
        path="/mcp",
        stateless_http=True,
        middleware=[] if settings.oauth_url else [Middleware(RequireBearer)],
    )
    uvicorn.run(app, host=settings.host, port=settings.port)
