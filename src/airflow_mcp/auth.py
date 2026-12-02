"""Forward caller Airflow tokens using the HTTP client's public auth flow."""

from collections.abc import AsyncGenerator
from ssl import SSLContext

import httpx2
from azure.core.exceptions import AzureError
from fastmcp.exceptions import ToolError
from fastmcp.server.auth.providers.azure import AzureProvider
from fastmcp.server.dependencies import get_access_token, get_http_headers

from airflow_mcp.config import Settings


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


def entra_proxy(settings: Settings) -> AzureProvider:
    assert settings.oauth_url and settings.client_secret and settings.upstream_scope
    identifier_uri, _, scope = settings.upstream_scope.rpartition("/")
    return AzureProvider(
        base_url=str(settings.oauth_url).rstrip("/"),
        client_id=str(settings.client_id),
        client_secret=settings.client_secret.get_secret_value(),
        tenant_id=str(settings.tenant_id),
        identifier_uri=identifier_uri,
        required_scopes=[scope],
        allowed_client_redirect_uris=["http://localhost:*", "http://127.0.0.1:*", "http://[::1]:*"],
        forward_resource=False,
        enable_cimd=False,
    )


class DelegatedAirflowAuth(httpx2.Auth):
    def __init__(self, settings: Settings, proxy: AzureProvider, verify: SSLContext | bool) -> None:
        self.settings = settings
        self.proxy = proxy
        self.verify = verify

    async def async_auth_flow(
        self, request: httpx2.Request
    ) -> AsyncGenerator[httpx2.Request, httpx2.Response]:
        assertion = get_access_token()
        if assertion is None:
            raise ToolError("Entra sign-in is required")

        settings = self.settings
        assert settings.client_secret and settings.airflow_scope
        try:
            credential = await self.proxy.get_obo_credential(assertion.token)
            token = await credential.get_token(settings.airflow_scope)

            async with httpx2.AsyncClient(
                timeout=settings.timeout_seconds, verify=self.verify, trust_env=False
            ) as airflow:
                exchange = await airflow.post(
                    f"{str(settings.airflow_url).rstrip('/')}/auth/token",
                    headers={"Authorization": f"Bearer {token.token}"},
                    json={},
                )
                exchange.raise_for_status()
                airflow_token = exchange.json()["access_token"]
            if not isinstance(airflow_token, str) or not airflow_token:
                raise ValueError("Invalid Airflow token")
        except (AzureError, httpx2.HTTPError, KeyError, TypeError, ValueError):
            raise ToolError("Airflow delegated sign-in failed") from None

        request.headers.pop("Cookie", None)
        request.headers["Authorization"] = f"Bearer {airflow_token}"
        yield request
