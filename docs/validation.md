# Validation and remaining acceptance

The public FastMCP client tests run over Streamable HTTP through the ASGI app.
They exercise both bundled OpenAPI versions, exact operation allowlisting,
pagination/filters and list caps, mapped instances, paged logs, write payloads,
permission-denial errors, unsafe-clear rejection, missing/invalid credentials,
and health routing. A barrier forces two users' token exchanges to overlap;
subsequent calls prove tokens are exchanged again and session cookies are not sent.

The separate extension tests sign RSA identity tokens and serve a local JWKS
endpoint. Claim/signature rejection includes expired tokens, wrong issuer,
audience or tenant, absent delegated scope or required role, malformed immutable
IDs and future `nbf`. The real API test starts an isolated Airflow process and
SQLite database, provisions only test users, calls FAB's real `/auth/token`, and
uses the issued tokens against `/api/v2/dags`. It checks Admin access, Public-role
denial, unknown identity mappings, inactive users and rejection of password fallback.
These tests do not mock Airflow's auth manager, JWT issuance or API authorization.

Run each supported version explicitly:

```sh
uv sync --project extension --locked
uv pip install --python extension/.venv/bin/python apache-airflow==3.3.2
extension/.venv/bin/pytest -c extension/pyproject.toml extension/tests -q
uv pip install --python extension/.venv/bin/python apache-airflow==3.4.0
extension/.venv/bin/pytest -c extension/pyproject.toml extension/tests -q
```

The extension lock currently resolves Airflow 3.4.0; the matrix deliberately pins
each tested Airflow version after syncing that lock. FAB stays pinned at 3.11.1.

## Local Kubernetes integration

Prerequisites: Docker, kind 0.31.0, kubectl, Helm, uv, and outbound access to
container/chart registries and Microsoft's public discovery document. Create a
**dedicated local kind cluster** and use its kubeconfig explicitly:

```sh
kind create cluster --name airflow-mcp-test --kubeconfig .tools/kubeconfig
# Install Gateway API 1.6.3 experimental and agentgateway 1.7.0 using docs/setup.md,
# passing --kubeconfig .tools/kubeconfig to kubectl and helm.
docker build -t airflow-mcp:local .
uv run python scripts/test_kubernetes.py --kubeconfig .tools/kubeconfig
```

Create `.tools` before the commands above. The test rejects a kubeconfig whose
current context is not `kind-airflow-mcp-test`. It installs fixtures only in the
local `airflow-mcp-integration`, `airflow-mcp-example` and `agentgateway-system`
namespaces. It restarts only the local test gateway to clear key caches. Use a
fresh disposable cluster rather than a cluster hosting other work.

The script validates all production examples against the installed Kubernetes and
CRD schemas using server-side dry run. It then adapts the examples to local JWKS
and Airflow fixtures, preserving the native `Entra` provider. Entra mode derives
HTTPS discovery URLs, so discovery uses Microsoft's public `common` tenant
metadata; no app registration, credentials, consent or real user login is involved.
All signing keys and identity tokens are generated locally. The test covers both
OAuth discovery paths, gateway-issued metadata URLs, unauthenticated rejection,
expired-token rejection, `mcp.admin` role enforcement, caller-token passthrough,
Airflow-token exchange, and an authenticated tool invocation.

Kind's default CNI does not enforce NetworkPolicy. The policy is schema-validated;
its enforcement must be confirmed with your deployment CNI and network selectors.
JWKS TLS is schema-validated in the production example; the local JWKS fixture
uses HTTP. The Airflow extension is tested separately against real Airflow; the
Kubernetes test uses a narrow Airflow API stub to verify the gateway boundary.

After testing, remove only your dedicated cluster when finished:

```sh
kind delete cluster --name airflow-mcp-test
```

## Interactive acceptance: unverified

MCP Inspector login against a **real Entra tenant has not been performed**. Before
using this deployment with real users:

1. Configure a real tenant/app registration, exact client callback paths, delegated
   scope consent and `mcp.admin` assignment as described in the setup guide.
2. Mount mappings to existing active Airflow users with different permissions.
3. Connect Inspector using Streamable HTTP to `https://YOUR_HOST/mcp`, complete
   OAuth/PKCE, list tools, and invoke a read.
4. Confirm a restricted user cannot perform a disallowed write and that an
   authorized user's trigger/pause/failed-task-clear operations follow Airflow RBAC.
5. Confirm discovery URLs and TLS externally, and verify NetworkPolicy enforcement.

Do not mark this interactive check complete based on the local signed-token tests.
