"""Request-local token exchange using the HTTP client's public auth flow."""

import json
from collections.abc import AsyncGenerator

import httpx2
from fastmcp.exceptions import ToolError
from fastmcp.server.dependencies import get_http_headers


class AirflowAuth(httpx2.Auth):
    requires_request_body = True
    requires_response_body = True

    async def async_auth_flow(
        self, request: httpx2.Request
    ) -> AsyncGenerator[httpx2.Request, httpx2.Response]:
        request.headers.pop("Cookie", None)
        headers = get_http_headers(include={"authorization"})
        authorization = headers.get("authorization", "")
        scheme, _, token = authorization.partition(" ")
        if scheme.lower() != "bearer" or not token.strip():
            raise ToolError("A caller bearer token is required")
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
        exchange = httpx2.Request(
            "POST",
            request.url.copy_with(path="/auth/token", query=None),
            headers={"Authorization": authorization},
            json={},
            extensions=request.extensions.copy(),
        )
        response = yield exchange
        if response.status_code != 201:
            raise ToolError(f"Airflow token exchange rejected (HTTP {response.status_code})")
        await response.aread()
        payload = response.json()
        access_token = payload.get("access_token")
        if not isinstance(access_token, str) or not access_token:
            raise ToolError("Airflow token exchange returned no access token")
        request.headers["Authorization"] = f"Bearer {access_token}"
        response = yield request
        if not response.is_success:
            raise ToolError(f"Airflow API rejected the request (HTTP {response.status_code})")
