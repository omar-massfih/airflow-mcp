from contextlib import aclosing
from types import SimpleNamespace

import httpx2
import pytest
from fastmcp import settings as fastmcp_settings

from airflow_mcp.auth import DelegatedAirflowAuth, entra_proxy
from airflow_mcp.config import Settings
from airflow_mcp.server import airflow_tls, create_server


@pytest.fixture
def settings(monkeypatch, tmp_path):
    monkeypatch.setattr(fastmcp_settings, "home", tmp_path)
    values = {
        "AIRFLOW_URL": "https://airflow.internal",
        "OAUTH_URL": "https://mcp.test",
        "TENANT_ID": "00000000-0000-0000-0000-000000000001",
        "CLIENT_ID": "00000000-0000-0000-0000-000000000002",
        "CLIENT_SECRET": "test-secret",
        "UPSTREAM_SCOPE": "api://00000000-0000-0000-0000-000000000002/access",
        "AIRFLOW_SCOPE": "api://00000000-0000-0000-0000-000000000003/exchange",
        "OPERATIONS": '["get_dags"]',
    }
    for key, value in values.items():
        monkeypatch.setenv(f"AIRFLOW_MCP_{key}", value)
    return Settings()


async def test_oauth_discovery_and_loopback_registration(settings, monkeypatch):
    monkeypatch.setattr(
        "airflow_mcp.server.download_spec",
        lambda _: {
            "openapi": "3.0.0",
            "info": {"title": "Airflow", "version": "1"},
            "paths": {
                "/api/v2/dags": {
                    "get": {"operationId": "get_dags", "responses": {"200": {"description": "OK"}}}
                }
            },
        },
    )
    app = create_server(settings).http_app(path="/mcp", stateless_http=True)
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=app), base_url="https://mcp.test"
    ) as client:
        for headers in ({}, {"Authorization": "Bearer invalid"}):
            response = await client.post("/mcp", headers=headers)
            assert response.status_code == 401
            assert (
                "https://mcp.test/.well-known/oauth-protected-resource/mcp"
                in response.headers["www-authenticate"]
            )
        metadata = (await client.get("/.well-known/oauth-authorization-server")).json()
        assert metadata["code_challenge_methods_supported"] == ["S256"]
        assert metadata["registration_endpoint"] == "https://mcp.test/register"
        for redirect, status in (
            ("http://127.0.0.1:12345/callback", 201),
            ("https://external.test/callback", 400),
        ):
            response = await client.post(
                "/register",
                json={"redirect_uris": [redirect], "token_endpoint_auth_method": "none"},
            )
            assert response.status_code == status


async def test_delegated_exchange_forwards_only_airflow_token(settings, monkeypatch):
    monkeypatch.setattr(
        "airflow_mcp.auth.get_access_token", lambda: SimpleNamespace(token="user-assertion")
    )
    proxy = entra_proxy(settings)

    async def get_token(scope):
        assert scope == settings.airflow_scope
        return SimpleNamespace(token="delegated-token")

    async def get_credential(assertion):
        assert assertion == "user-assertion"
        return SimpleNamespace(get_token=get_token)

    monkeypatch.setattr(proxy, "get_obo_credential", get_credential)

    def exchange(request):
        assert request.url == "https://airflow.internal/auth/token"
        assert request.headers["Authorization"] == "Bearer delegated-token"
        return httpx2.Response(201, json={"access_token": "airflow-token"})

    create_client = httpx2.AsyncClient
    monkeypatch.setattr(
        "airflow_mcp.auth.httpx2.AsyncClient",
        lambda **kwargs: create_client(transport=httpx2.MockTransport(exchange), **kwargs),
    )
    auth = DelegatedAirflowAuth(settings, proxy, True)
    request = httpx2.Request(
        "GET", "https://airflow.internal/api/v2/dags", headers={"Cookie": "x=y"}
    )
    async with aclosing(auth.async_auth_flow(request)) as flow:
        authenticated = await anext(flow)
    assert authenticated.headers["Authorization"] == "Bearer airflow-token"
    assert "Cookie" not in authenticated.headers


def test_invalid_ca_fails_closed(settings, tmp_path):
    import ssl

    ca = tmp_path / "ca.crt"
    ca.write_text("invalid certificate")
    with pytest.raises(ssl.SSLError):
        airflow_tls(settings.model_copy(update={"airflow_ca_file": ca}))
