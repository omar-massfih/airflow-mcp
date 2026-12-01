# airflow-mcp

A Python 3.12 MCP server for Airflow 3, with per-user Microsoft Entra authentication.
FastMCP 4.2.6 generates a curated set of tools from the bundled official Airflow
3.3.2 OpenAPI specification. Compatibility checks cover Airflow 3.3.2 and 3.4.0 with
FAB provider 3.11.1.

The server exposes DAGs, DAG runs, tasks, task instances (including mapped tasks),
logs, import errors, health and version. Writes are limited to triggering a run,
changing `is_paused`, and clearing failed task instances in one specified run.
Clear defaults to a dry run; set `dry_run=false` to perform it. `only_failed=true`
is required, and past/future runs and running tasks cannot be included. List limits
are 1–100; pagination and upstream filters remain available. Variables, connections,
configuration, deletion and administration are excluded.

```text
MCP client → agentgateway (Entra OAuth, JWT, mcp.admin)
           → FastMCP (caller bearer token)
           → Airflow /auth/token (independent validation + existing-user lookup)
           → Airflow /api/v2 (Airflow token + existing RBAC)
```

Each invocation exchanges the caller's token once. Credentials stay on individual
requests; there is no shared identity, token cache, automatic write retry or
forwarded client cookie. The HTTP client's lifetime belongs to the server.

## Run locally

Install [uv](https://docs.astral.sh/uv/), then:

```sh
uv sync --locked
export AIRFLOW_MCP_AIRFLOW_URL=https://airflow.example.com
uv run airflow-mcp
```

The server listens on port 8000, with stateless Streamable HTTP at `/mcp` and a
separate `/healthz`. Optional settings are `AIRFLOW_MCP_HOST`, `AIRFLOW_MCP_PORT`
and `AIRFLOW_MCP_TIMEOUT_SECONDS` (default 30). Configure the Airflow deployment's
root URL. For OAuth login, put the gateway in front as described in
[the setup guide](docs/setup.md). Direct requests need a caller bearer token, and
tool invocations require the Airflow extension below.

## Install the Airflow extension

Build `extension/` as a separate wheel and install it into the Airflow environment:

```sh
uv build --project extension
# In your Airflow image/environment:
pip install /path/to/airflow_mcp_entra-0.1.0-py3-none-any.whl
```

Set `AIRFLOW__CORE__AUTH_MANAGER=airflow_mcp_entra.auth_manager.EntraFabAuthManager`
and configure `AIRFLOW_ENTRA_TENANT_ID`, `AIRFLOW_ENTRA_AUDIENCE` (the bare v2
application/client ID) and `AIRFLOW_ENTRA_MAPPING_FILE`. See
[example configuration](docs/configuration.env.example) and
[identity mappings](docs/identity-mappings.example.json). The mapping file uses
nested tenant UUID → object UUID → existing Airflow username. Mount it read-only
and restart the API server when it changes. The extension requires delegated scope
`mcp_access` and app role `mcp.admin`; both are configurable through
`AIRFLOW_ENTRA_REQUIRED_SCOPE` and `AIRFLOW_ENTRA_REQUIRED_ROLE`.

Only existing active FAB users can exchange tokens. Their roles stay unchanged.
The extension replaces password-based API token creation with bearer-token
exchange; it never falls back to a password or shared account. Existing browser
login configuration remains managed by FAB. The MCP image does not install Airflow
or the extension.

## Kubernetes and releases

[deploy/base](deploy/base) is a Kustomize example with placeholders; configure it
before applying. It includes the Deployment, ClusterIP Service, probes,
NetworkPolicy, MCP backend, HTTPRoute, Entra policy and TLS/JWKS backend.
[Setup instructions](docs/setup.md) describe gateway prerequisites, namespace,
network and callback configuration. No live Entra registration or production
deployment is created by this repository.

CI builds both wheels and the container, checks Python, tests both Airflow versions,
and runs a local Kubernetes gateway test. Version tags publish a multi-platform
GHCR image, for example `v0.1.0` → `ghcr.io/omar-massfih/airflow-mcp:0.1.0`.
PyPI publishing is deferred. The example image tag becomes available only after a
release tag passes CI; use a locally built image before then.

## Validate

```sh
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest -q
uv sync --project extension --locked
extension/.venv/bin/pytest -c extension/pyproject.toml extension/tests -q
uv build
uv build --project extension
kubectl kustomize deploy/base
docker build -t airflow-mcp:local .
```

See [validation details](docs/validation.md) for version-specific real FAB tests,
local gateway integration, and the outstanding interactive Entra acceptance check.

Application code is MIT licensed. Bundled Apache Airflow specifications retain
Apache-2.0 licensing and include [provenance and attribution](src/airflow_mcp/spec/PROVENANCE.md).
