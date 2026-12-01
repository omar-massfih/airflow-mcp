# Setup

Use one MCP server instance per Airflow deployment. Install the separate extension
in Airflow before connecting the gateway. Existing Airflow users and roles are the
source of authorization.

## Airflow

1. Use Python 3.12, Airflow 3.3.2 or 3.4.0, and FAB provider 3.11.1. Build and install
   the extension wheel in your Airflow API server image. Keep provider versions
   consistent with your Airflow deployment's constraints.
2. Configure `AIRFLOW__CORE__AUTH_MANAGER` and the `AIRFLOW_ENTRA_*` settings shown
   in [configuration.env.example](configuration.env.example). Mount the
   [mapping file](identity-mappings.example.json) read-only. Replace all example
   UUIDs and usernames with operator-approved values. Use the immutable Entra
   object ID (`oid`) together with tenant ID (`tid`), never an email or display name.
3. Restart the Airflow API server. The hook validates RS256 signatures using
   tenant-specific Entra JWKS, exact v2 issuer/audience, expiry, delegated scope,
   role and immutable IDs. It looks up an active existing FAB user, and Airflow
   issues its regular API token. No users or roles are created or modified.
4. Allow Airflow API servers to reach the tenant's Microsoft JWKS endpoint over
   HTTPS. JWKS may be cached by PyJWT; bearer tokens are never cached. Mapping and
   extension settings are loaded per process and require an API-server restart
   after edits. `AIRFLOW_ENTRA_JWKS_URL` is an override for local integration tests;
   leave it unset for Entra deployments.

## Entra public client

Follow the [agentgateway Entra guide](https://agentgateway.dev/docs/kubernetes/latest/documentation/mcp/auth/entra/):

1. Register a public client application in your chosen tenant; no registration is
   created by this repository. Set access token version to 2.
2. Expose `api://CLIENT_ID/mcp_access` as a delegated scope and grant consent as
   required by your tenant. Create the app role `mcp.admin` and assign it to the
   users or groups that may use MCP. Airflow permissions still apply separately.
3. Register each client's exact loopback callback path under **Mobile and desktop
   applications**. For MCP Inspector, register both
   `http://localhost/oauth/callback` and `http://localhost/oauth/callback/debug`;
   for Claude Code, register `http://localhost/callback`. Confirm callback paths
   for other clients in their documentation. Entra ignores loopback ports but
   matches paths. Use PKCE; these examples do not configure confidential clients.
4. Use the bare application/client ID as the extension audience and in the gateway
   `audiences` list for v2 access tokens. Use the same tenant, audience, delegated
   scope and app role throughout.

## Gateway and Kubernetes

The examples were checked with Gateway API 1.6.3 experimental CRDs and
agentgateway 1.7.0. The Entra bridge requires a compatible gateway; a generic JWT
proxy does not supply the client registration and OAuth metadata bridge.

Install prerequisites using the [official installation guide](https://agentgateway.dev/docs/kubernetes/latest/documentation/quickstart/install/).
For a local test cluster, the explicit versions are:

```sh
kubectl apply --server-side -f https://github.com/kubernetes-sigs/gateway-api/releases/download/v1.6.3/experimental-install.yaml
helm upgrade --install agentgateway-crds oci://cr.agentgateway.dev/charts/agentgateway-crds --namespace agentgateway-system --create-namespace --version v1.7.0
helm upgrade --install agentgateway oci://cr.agentgateway.dev/charts/agentgateway --namespace agentgateway-system --version v1.7.0 --wait
```

For a deployment, provide an existing `agentgateway-proxy` Gateway in
`agentgateway-system` with an HTTPS listener, a certificate for your MCP hostname,
and permission for routes from your application namespace. The examples reference
that Gateway; they do not create it or your public DNS/certificates. If TLS terminates
at a trusted ingress in front, configure its forwarding behavior and ensure the
gateway advertises the externally reachable HTTPS URL. See the Entra guide's
external URL instructions before setting `authorizationServers`.

Configure a Kustomize overlay or copy the example and replace:

- `airflow-mcp-example` with your namespace (create it separately).
- `mcp.example.com`, `TENANT_ID`, `CLIENT_ID`, and the Airflow root URL.
- The image tag/digest with an image you built or a published version tag.
- The NetworkPolicy's documentation range `192.0.2.0/24` with your Airflow endpoint's
  CIDR and port, or namespace/pod selectors for an in-cluster service. Match your
  DNS and gateway namespace selectors to the cluster. A NetworkPolicy-capable CNI
  is required for enforcement; kind's default CNI does not enforce this policy.

Render the overlay and use server-side dry-run validation before applying it.
The Service stays ClusterIP, and only gateway namespace traffic is allowed to the
MCP pod. `enableServiceLinks=false` avoids Kubernetes injecting service variables
that collide with application settings.

The MCP backend uses `policies.auth.passthrough: {}` to restore the caller token
following JWT validation. Do not replace it with a static backend account. Route
all three prefixes through the same authenticated HTTPRoute:

```text
/mcp
/.well-known/oauth-protected-resource/mcp
/.well-known/oauth-authorization-server/mcp
```

The gateway serves discovery and client registration before JWT enforcement. It
requires a valid JWT and the `mcp.admin` role for MCP access. The authorization
server prefix also covers the bridged authorization/token/registration paths.
Keep both metadata paths; a correct challenge cannot repair a missing route.
The JWKS backend originates verified TLS to `login.microsoftonline.com` using
system CA certificates.

The probe endpoint reports local process health and does not make authenticated
Airflow calls. Check upstream access by invoking a tool with an authenticated user.
Do not expose `/healthz` as an MCP tool or put tokens in probe settings.
