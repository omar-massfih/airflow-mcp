# Validation

The compatibility tests run over Streamable HTTP through the ASGI app using mock
Airflow responses. The test suite requires HTTPS access to `raw.githubusercontent.com`
to download the official Airflow 3.3.2 and 3.4.0 specifications once per test
session. Tests keep both in memory and mock the startup version lookup and spec
download.
They cover:

- One version lookup and one matching spec download per server construction.
- Startup failure on HTTP errors, timeouts, invalid version responses, invalid schemas, and missing operations.
- Explicit operation allowlisting and rejection of unsupported tools.
- Pagination, filters and the 100-item list cap.
- Mapped task instances and paged logs.
- Trigger, pause and clear payloads, without automatic retries.
- Rejection of clears without a specific run or with unsafe selection flags.
- Missing bearer credentials, upstream authentication/permission failures and health routing.
- Concurrent callers with different Airflow tokens and permissions.
- Direct bearer forwarding, with no token exchange, shared credentials or forwarded cookies.

A barrier forces requests from two callers to overlap. The mock Airflow API permits
one and denies the other; the tests assert that each request carries the correct
caller's token. A subsequent request also checks that an upstream session cookie
is not reused for authentication.

Run the checks with Python 3.12 and the committed lockfile:

```sh
uv sync --locked
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest -q
uv build
docker build -t airflow-mcp:local .
```

CI runs these checks and builds the server container. Version-tag publication
requires successful verification.

## Live Airflow acceptance

The automated suite validates generated requests and response schemas using mocks.
Before connecting real users, run the server against your Airflow deployment with
existing API tokens and verify list/log responses, pagination and permission denials.
Exercise mutations in a test DAG; start failed-task clearing with `dry_run=true`.
Check that expired tokens fail and that users with different roles retain their
existing Airflow permissions. These deployment-specific checks are not represented
as live integration tests in this server-only change.
