import asyncio
import json
from contextlib import asynccontextmanager

import httpx2
import pytest
import yaml
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp.exceptions import ToolError
from pydantic import ValidationError
from starlette.middleware import Middleware

from airflow_mcp.config import Settings
from airflow_mcp.server import RequireBearer, create_server, validate_airflow_request


@pytest.fixture(scope="session")
def official_specs():
    specs = {}
    for version in ("3.3.2", "3.4.0"):
        url = (
            f"https://raw.githubusercontent.com/apache/airflow/{version}/"
            "airflow-core/src/airflow/api_fastapi/core_api/openapi/v2-rest-api-generated.yaml"
        )
        response = httpx2.get(url, timeout=30)
        response.raise_for_status()
        specs[version] = response.content
    return specs


@pytest.fixture
def mock_download(monkeypatch):
    def install(
        content=b"",
        *,
        version="3.3.2",
        version_content=None,
        version_status=200,
        status=200,
        timeout=False,
    ):
        downloads = []

        def get(url, **kwargs):
            downloads.append((url, kwargs))
            request = httpx2.Request("GET", url)
            if request.url.host == "airflow.test":
                assert request.url.path == "/api/v2/version"
                if version_content is not None:
                    return httpx2.Response(version_status, content=version_content, request=request)
                return httpx2.Response(version_status, json={"version": version}, request=request)
            if timeout:
                raise httpx2.ReadTimeout("spec download timed out", request=request)
            return httpx2.Response(status, content=content, request=request)

        monkeypatch.setattr(httpx2, "get", get)
        return downloads

    return install


def test_airflow_url_requires_https(monkeypatch):
    monkeypatch.setenv("AIRFLOW_MCP_AIRFLOW_URL", "http://airflow.test")
    with pytest.raises(ValidationError, match="URL scheme should be 'https'"):
        Settings()


@pytest.fixture
def settings():
    return Settings(
        airflow_url="https://airflow.test",
        operations=frozenset({"get_version"}),
        timeout_seconds=7,
    )


@pytest.fixture(params=["3.3.2", "3.4.0"])
def backend(request, official_specs, mock_download, settings):
    downloads = mock_download(official_specs[request.param], version=request.param)
    calls = []

    async def upstream(req):
        calls.append(req)
        barrier = getattr(app.state, "request_barrier", None)
        if barrier is not None:
            await barrier.wait()
        if req.headers["authorization"] == "Bearer invalid":
            return httpx2.Response(401, json={"detail": "invalid"})
        if req.url.path == "/api/v2/version":
            return httpx2.Response(200, json={"version": request.param, "git_version": None})
        if req.method != "GET" or req.headers["authorization"] == "Bearer denied":
            return httpx2.Response(403, json={"detail": "permission denied"})
        if req.url.path.endswith("/logs/1"):
            return httpx2.Response(200, json={"content": [], "continuation_token": None})
        key = "task_instances" if "/taskInstances" in req.url.path else "dags"
        return httpx2.Response(
            200,
            json={key: [], "total_entries": 0},
            headers={"Set-Cookie": "session=upstream; Path=/"},
        )

    server = create_server(
        settings.model_copy(
            update={
                "operations": frozenset(
                    {
                        "get_dags",
                        "get_version",
                        "get_mapped_task_instances",
                        "get_log",
                        "trigger_dag_run",
                        "patch_dag",
                        "post_clear_task_instances",
                    }
                )
            }
        ),
        transport=httpx2.MockTransport(upstream),
    )
    app = server.http_app(
        path="/mcp",
        stateless_http=True,
        json_response=True,
        middleware=[Middleware(RequireBearer)],
    )

    @asynccontextmanager
    async def connect(user="alice"):
        def factory(**kwargs):
            return httpx2.AsyncClient(
                transport=httpx2.ASGITransport(app=app),
                **kwargs,
            )

        transport = StreamableHttpTransport(
            "http://mcp.test/mcp",
            headers={"Authorization": f"Bearer {user}"},
            httpx_client_factory=factory,
        )
        async with Client(transport) as client:
            yield client

    assert len(downloads) == 2
    yield app, connect, calls
    assert len(downloads) == 2


async def test_interface_and_pagination(backend):
    app, connect, calls = backend
    async with app.router.lifespan_context(app), connect() as client:
        tools = await client.list_tools()
        schemas = {tool.name: tool.input_schema for tool in tools}
        limit = schemas["get_dags"]["properties"]["limit"]
        assert (limit["minimum"], limit["maximum"]) == (1, 100)
        clear = schemas["post_clear_task_instances"]
        assert {"dag_id", "dag_run_id", "only_failed"} <= set(clear["required"])
        assert clear["properties"]["dag_run_id"]["minLength"] == 1
        assert clear["properties"]["only_failed"]["const"] is True
        for flag in ("include_future", "include_past", "only_running"):
            assert clear["properties"][flag]["const"] is False
        await client.call_tool("get_dags", {"limit": 100, "offset": 10, "tags": ["example"]})
        req = calls[-1]
        assert req.url.params["limit"] == "100"
        assert req.url.params["offset"] == "10"
        assert req.url.params.get_list("tags") == ["example"]
        assert req.headers["authorization"] == "Bearer alice"
        before = len(calls)
        for name, args in [
            ("get_dags", {"limit": 101}),
            ("get_dags", {"limit": 0}),
            ("get_variables", {}),
            ("delete_dag", {"dag_id": "example"}),
        ]:
            with pytest.raises(ToolError):
                await client.call_tool(name, args)
        assert len(calls) == before


async def test_non_integer_limit_raises_tool_error():
    request = httpx2.Request("GET", "https://airflow.test/api/v2/dags", params={"limit": "bad"})

    with pytest.raises(ToolError, match="List limit must be an integer between 1 and 100"):
        await validate_airflow_request(request)


async def test_mapped_instances_and_logs(backend):
    app, connect, calls = backend
    args = {"dag_id": "example", "dag_run_id": "run-1", "task_id": "mapped"}
    async with app.router.lifespan_context(app), connect() as client:
        await client.call_tool("get_mapped_task_instances", {**args, "limit": 10, "offset": 2})
        assert calls[-1].url.path.endswith("/mapped/listMapped")
        await client.call_tool(
            "get_log",
            {
                **args,
                "try_number": 1,
                "map_index": 3,
                "token": "next-page",
                "accept": "application/json",
            },
        )
        req = calls[-1]
        assert req.url.params["map_index"] == "3"
        assert req.url.params["token"] == "next-page"


@pytest.mark.parametrize(
    ("name", "args", "method", "suffix", "expected"),
    [
        (
            "trigger_dag_run",
            {"dag_id": "example", "logical_date": None, "conf": {"key": "value"}},
            "POST",
            "/dagRuns",
            {"logical_date": None, "conf": {"key": "value"}},
        ),
        (
            "patch_dag",
            {"dag_id": "example", "is_paused": True},
            "PATCH",
            "/example",
            {"is_paused": True},
        ),
        (
            "post_clear_task_instances",
            {"dag_id": "example", "dag_run_id": "run-1", "only_failed": True, "dry_run": False},
            "POST",
            "/clearTaskInstances",
            {"dag_run_id": "run-1", "only_failed": True, "dry_run": False},
        ),
    ],
)
async def test_write_payload_and_permission_denial(backend, name, args, method, suffix, expected):
    app, connect, calls = backend
    async with app.router.lifespan_context(app), connect() as client:
        with pytest.raises(ToolError, match="403"):
            await client.call_tool(name, args)
        assert len(calls) == 1  # one write; no token exchange or retries
        req = calls[-1]
        assert req.method == method and req.url.path.endswith(suffix)
        body = json.loads(req.content)
        assert all(body[k] == v for k, v in expected.items())


@pytest.mark.parametrize(
    "changes",
    [
        {"only_failed": False},
        {"dag_run_id": None},
        {"dag_run_id": ""},
        {"dag_run_id": "~"},
        {"include_future": True},
        {"include_past": True},
        {"only_running": True},
    ],
)
async def test_unsafe_clear_rejected_without_network(backend, changes):
    app, connect, calls = backend
    async with app.router.lifespan_context(app), connect() as client:
        with pytest.raises(ToolError):
            await client.call_tool(
                "post_clear_task_instances",
                {
                    "dag_id": "example",
                    "dag_run_id": "run-1",
                    "only_failed": True,
                    **changes,
                },
            )
        assert not calls


async def test_concurrent_caller_tokens_and_no_cookies(backend):
    app, connect, calls = backend
    app.state.request_barrier = asyncio.Barrier(2)
    async with (
        app.router.lifespan_context(app),
        connect("alice") as alice,
        connect("denied") as bob,
    ):
        results = await asyncio.gather(
            alice.call_tool("get_dags", {}),
            bob.call_tool("get_dags", {}, raise_on_error=False),
        )
        assert not results[0].is_error
        assert results[1].is_error
        api_auth = [r.headers["authorization"] for r in calls if r.url.path == "/api/v2/dags"]
        assert sorted(api_auth) == ["Bearer alice", "Bearer denied"]
        assert len(calls) == 2
        app.state.request_barrier = None
        await alice.call_tool("get_dags", {})
        assert len(calls) == 3
        assert all(r.url.path != "/auth/token" for r in calls)
        assert all("cookie" not in r.headers for r in calls)


async def test_missing_and_invalid_credentials(backend):
    app, connect, calls = backend
    async with app.router.lifespan_context(app):
        async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app)) as http:
            assert (await http.post("http://mcp.test/mcp")).status_code == 401
            assert (await http.get("http://mcp.test/healthz")).status_code == 200
        async with connect("invalid") as client:
            with pytest.raises(ToolError, match="401"):
                await client.call_tool("get_dags", {})
        assert len(calls) == 1 and calls[0].url.path == "/api/v2/dags"


def test_download_per_server_construction(official_specs, mock_download, settings):
    downloads = mock_download(official_specs["3.3.2"])

    create_server(settings)
    assert len(downloads) == 2
    create_server(settings)
    assert (
        downloads
        == [
            (
                "https://airflow.test/api/v2/version",
                {"timeout": 7, "verify": True, "trust_env": False},
            ),
            (
                "https://raw.githubusercontent.com/apache/airflow/3.3.2/"
                "airflow-core/src/airflow/api_fastapi/core_api/openapi/v2-rest-api-generated.yaml",
                {"timeout": 7, "verify": True},
            ),
        ]
        * 2
    )


@pytest.mark.parametrize("version", ["3.3.2", "3.4.0"])
async def test_default_tools_are_read_only(official_specs, mock_download, monkeypatch, version):
    monkeypatch.delenv("AIRFLOW_MCP_OPERATIONS", raising=False)
    mock_download(official_specs[version], version=version)
    server = create_server(Settings(airflow_url="https://airflow.test"))

    async with Client(server) as client:
        tools = await client.list_tools()

    assert tools
    assert all(tool.annotations and tool.annotations.read_only_hint is True for tool in tools)


async def test_openapi_settings_from_environment(official_specs, mock_download, monkeypatch):
    monkeypatch.setenv("AIRFLOW_MCP_OPERATIONS", '["get_version"]')
    monkeypatch.setenv("AIRFLOW_MCP_TIMEOUT_SECONDS", "15")
    downloads = mock_download(official_specs["3.4.0"], version="3.4.0")

    server = create_server(Settings(airflow_url="https://airflow.test"))

    assert downloads[1] == (
        "https://raw.githubusercontent.com/apache/airflow/3.4.0/"
        "airflow-core/src/airflow/api_fastapi/core_api/openapi/v2-rest-api-generated.yaml",
        {"timeout": 15, "verify": True},
    )
    async with Client(server) as client:
        assert [tool.name for tool in await client.list_tools()] == ["get_version"]


@pytest.mark.parametrize(
    ("kwargs", "error", "message"),
    [
        ({"version_status": 503}, httpx2.HTTPStatusError, "503"),
        (
            {"version_content": b"<html>Bad gateway</html>"},
            ValueError,
            "/api/v2/version.*invalid JSON",
        ),
        ({"version": None}, ValueError, "must return a release version"),
        ({"version": "../main"}, ValueError, "must return a release version"),
    ],
)
def test_version_failure_prevents_spec_download(mock_download, settings, kwargs, error, message):
    requests = mock_download(**kwargs)
    with pytest.raises(error, match=message):
        create_server(settings)
    assert [url for url, _ in requests] == ["https://airflow.test/api/v2/version"]


@pytest.mark.parametrize(
    ("response", "error", "message"),
    [
        ({"status": 503}, httpx2.HTTPStatusError, "503"),
        ({"timeout": True}, httpx2.ReadTimeout, "timed out"),
        ({"content": b"paths: ["}, yaml.YAMLError, "while parsing"),
        ({"content": b"[]"}, ValueError, "expected a mapping"),
        (
            {"content": b"openapi: 3.1.0\ninfo: {title: Test, version: '2'}\npaths: {}"},
            ValueError,
            "could not map Airflow operations",
        ),
    ],
)
def test_download_failure_prevents_server_construction(
    mock_download, response, error, message, settings
):
    downloads = mock_download(**response)
    with pytest.raises(error, match=message):
        create_server(settings)
    assert len(downloads) == 2


@pytest.mark.parametrize("version", ["3.3.2", "3.4.0"])
def test_duplicate_operation_prevents_startup(official_specs, mock_download, version, settings):
    spec = yaml.safe_load(official_specs[version])
    spec["paths"]["/api/v2/duplicate-version"] = {
        "get": spec["paths"]["/api/v2/version"]["get"].copy()
    }
    mock_download(yaml.safe_dump(spec).encode(), version=version)

    with pytest.raises(ValueError, match=r"^Duplicate Airflow operations: get_version$"):
        create_server(settings)


def test_invalid_operation_schema_prevents_startup(official_specs, mock_download, settings):
    spec = yaml.safe_load(official_specs["3.3.2"])
    spec["paths"]["/api/v2/version"]["get"]["responses"] = []
    mock_download(yaml.safe_dump(spec).encode())

    with pytest.raises(ValueError, match="Invalid OpenAPI schema"):
        create_server(settings)
