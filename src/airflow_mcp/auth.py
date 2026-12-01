"""Forward caller Airflow tokens using the HTTP client's public auth flow."""

import json
from collections.abc import AsyncGenerator

import httpx2
from fastmcp.exceptions import ToolError
from fastmcp.server.dependencies import get_http_headers


class AirflowAuth(httpx2.Auth):
    async def async_auth_flow(
        self, request: httpx2.Request
    ) -> AsyncGenerator[httpx2.Request, httpx2.Response]:
        request.headers.pop("Cookie", None)
        headers = get_http_headers(include={"authorization"})
        authorization = headers.get("authorization", "")
        scheme, _, token = authorization.partition(" ")
        if scheme.lower() != "bearer" or not token.strip():
            raise ToolError("A caller Airflow bearer token is required")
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
        request.headers["Authorization"] = authorization
        response = yield request
        if not response.is_success:
            raise ToolError(f"Airflow API rejected the request (HTTP {response.status_code})")
