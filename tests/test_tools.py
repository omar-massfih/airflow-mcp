import asyncio
import json
from contextlib import asynccontextmanager

import httpx2
import pytest
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport
from fastmcp.exceptions import ToolError
from starlette.middleware import Middleware

from airflow_mcp.config import Settings
from airflow_mcp.http import RequireBearer
from airflow_mcp.openapi import NAMES
from airflow_mcp.server import create_server


@pytest.fixture(params=["3.3.2", "3.4.0"])
def backend(request):
    calls = []

    async def upstream(req):
        calls.append(req)
        if req.url.path == "/auth/token":
            if req.headers["authorization"] == "Bearer invalid":
                return httpx2.Response(401, json={"detail": "invalid"})
            user = req.headers["authorization"].split()[-1]
            barrier = getattr(app.state, "exchange_barrier", None)
            if barrier is not None:
                await barrier.wait()
            return httpx2.Response(
                201,
                json={"access_token": f"airflow-{user}"},
                headers={"Set-Cookie": f"session={user}; Path=/"},
            )
        if req.url.path == "/api/v2/version":
            return httpx2.Response(200, json={"version": request.param, "git_version": None})
        if req.method != "GET" or req.headers["authorization"] == "Bearer airflow-denied":
            return httpx2.Response(403, json={"detail": "permission denied"})
        if req.url.path.endswith("/logs/1"):
            return httpx2.Response(200, json={"content": [], "continuation_token": None})
        key = "task_instances" if "/taskInstances" in req.url.path else "dags"
        return httpx2.Response(200, json={key: [], "total_entries": 0})

    server = create_server(
        Settings(airflow_url="https://airflow.test"),
        spec_version=request.param,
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

    return app, connect, calls


async def test_interface_and_pagination(backend):
    app, connect, calls = backend
    async with app.router.lifespan_context(app), connect() as client:
        tools = await client.list_tools()
        assert {t.name for t in tools} == set(NAMES.values())
        await client.call_tool("get_dags", {"limit": 100, "offset": 10, "tags": ["example"]})
        req = calls[-1]
        assert req.url.params["limit"] == "100"
        assert req.url.params["offset"] == "10"
        assert req.url.params.get_list("tags") == ["example"]
        assert req.headers["authorization"] == "Bearer airflow-alice"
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
            "set_dag_paused",
            {"dag_id": "example", "is_paused": True},
            "PATCH",
            "/example",
            {"is_paused": True},
        ),
        (
            "clear_failed_task_instances",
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
        assert len(calls) == 2  # one exchange and one write; no retries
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
                "clear_failed_task_instances",
                {
                    "dag_id": "example",
                    "dag_run_id": "run-1",
                    "only_failed": True,
                    **changes,
                },
            )
        assert not calls


async def test_concurrent_users_and_no_fallback(backend):
    app, connect, calls = backend
    app.state.exchange_barrier = asyncio.Barrier(2)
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
        assert sorted(api_auth) == ["Bearer airflow-alice", "Bearer airflow-denied"]
        assert len([r for r in calls if r.url.path == "/auth/token"]) == 2
        app.state.exchange_barrier = None
        await alice.call_tool("get_dags", {})
        assert len([r for r in calls if r.url.path == "/auth/token"]) == 3
        assert all("cookie" not in r.headers for r in calls)
    # HTTP guard checks missing credentials while health stays public.


async def test_missing_and_invalid_credentials(backend):
    app, connect, calls = backend
    async with app.router.lifespan_context(app):
        async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app)) as http:
            assert (await http.post("http://mcp.test/mcp")).status_code == 401
            assert (await http.get("http://mcp.test/healthz")).status_code == 200
        async with connect("invalid") as client:
            with pytest.raises(ToolError, match="401"):
                await client.call_tool("get_dags", {})
        assert len(calls) == 1 and calls[0].url.path == "/auth/token"
