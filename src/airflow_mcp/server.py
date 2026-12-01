"""Generate a deliberately limited Airflow MCP interface."""

import re
from collections.abc import AsyncIterator

import httpx2
from fastmcp import FastMCP
from fastmcp.server.lifespan import lifespan
from fastmcp.server.providers.openapi import (
    MCPType,
    OpenAPIResource,
    OpenAPIResourceTemplate,
    OpenAPITool,
    RouteMap,
)
from fastmcp.utilities.openapi import HTTPRoute
from mcp.types import ToolAnnotations
from starlette.requests import Request
from starlette.responses import JSONResponse

from airflow_mcp.auth import AirflowAuth
from airflow_mcp.config import Settings
from airflow_mcp.openapi import NAMES, READS, WRITES, load_spec


def annotate(
    route: HTTPRoute,
    component: OpenAPITool | OpenAPIResource | OpenAPIResourceTemplate,
) -> None:
    """Advertise reads and mutations accurately to MCP clients."""
    if isinstance(component, OpenAPITool):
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
    spec_version: str = "3.3.2",
) -> FastMCP:
    """Build the generated interface, with client lifetime owned by the server."""
    client = httpx2.AsyncClient(
        base_url=str(settings.airflow_url),
        timeout=settings.timeout_seconds,
        auth=AirflowAuth(),
        transport=transport,
        follow_redirects=False,
        trust_env=False,
    )

    @lifespan
    async def client_lifespan(server: FastMCP) -> AsyncIterator[dict[str, object]]:
        async with client:
            yield {}

    spec = load_spec(spec_version)
    maps = []
    for path, operations in spec["paths"].items():
        for method, operation in operations.items():
            if operation.get("operationId") in READS | WRITES:
                maps.append(
                    RouteMap(
                        methods=[method.upper()],
                        pattern=f"^{re.escape(path)}$",
                        mcp_type=MCPType.TOOL,
                    )
                )
    maps.append(RouteMap(mcp_type=MCPType.EXCLUDE))
    server = FastMCP.from_openapi(
        openapi_spec=spec,
        client=client,
        name="Airflow",
        route_maps=maps,
        mcp_names=NAMES,
        mcp_component_fn=annotate,
        forward_client_headers=False,
        lifespan=client_lifespan,
        strict_input_validation=True,
        tasks=False,
    )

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
