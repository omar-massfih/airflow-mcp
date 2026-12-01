"""Enforce HTTP request safeguards at the MCP and Airflow boundaries."""

import json

import httpx2
from fastmcp.exceptions import ToolError
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import JSONResponse, Response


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
    if limit is not None and not 1 <= int(limit) <= 100:
        raise ToolError("List limit must be between 1 and 100")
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
