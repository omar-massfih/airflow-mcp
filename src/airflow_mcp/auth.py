"""Forward caller Airflow tokens using the HTTP client's public auth flow."""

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
        request.headers["Authorization"] = authorization
        yield request
