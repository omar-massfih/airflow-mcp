"""Exercise gateway discovery/auth in a dedicated, pre-provisioned kind cluster."""

import argparse
import json
import os
import socket
import subprocess
import time
from pathlib import Path

import httpx2
import jwt
import yaml
from cryptography.hazmat.primitives.asymmetric import rsa

ROOT = Path(__file__).resolve().parents[1]
NAMESPACE = "airflow-mcp-integration"
ORIGIN = f"http://identity.{NAMESPACE}.svc.cluster.local:8001"
ISSUER = "https://login.microsoftonline.com/common/v2.0"


def test_resources(jwk):
    """Adapt the production examples to a local-only identity and Airflow fixture."""
    resources = list(
        yaml.safe_load_all(
            subprocess.check_output(
                ["kubectl", "kustomize", str(ROOT / "deploy/base")],
                text=True,
            )
        )
    )
    resources = [r for r in resources if r["kind"] != "BackendTLSPolicy"]
    for resource in resources:
        resource["metadata"]["namespace"] = NAMESPACE
        kind, name, spec = resource["kind"], resource["metadata"]["name"], resource["spec"]
        if kind == "Deployment":
            container = spec["template"]["spec"]["containers"][0]
            container["image"] = "airflow-mcp:local"
            container["imagePullPolicy"] = "Never"
            spec["template"]["metadata"]["annotations"] = {"test-run": jwk["n"][:24]}
            container["env"][0]["value"] = ORIGIN
        elif kind == "HTTPRoute":
            spec.pop("hostnames")
        elif kind == "AgentgatewayBackend" and name == "entra-jwks":
            spec["static"] = {"host": f"identity.{NAMESPACE}.svc.cluster.local", "port": 8001}
        elif kind == "AgentgatewayPolicy":
            auth = spec["traffic"]["jwtAuthentication"]
            provider = auth["providers"][0]
            provider.update(issuer=ISSUER, audiences=["local-test"])
            remote = provider["jwks"]["remote"]
            remote["backendRef"]["port"] = 8001
            remote["jwksPath"] = "/keys/" + jwk["n"][:24]
            auth["mcp"]["clientId"] = "local-test"
            auth["mcp"]["resourceMetadata"]["scopesSupported"] = ["api://local-test/mcp_access"]
        elif kind == "NetworkPolicy":
            spec["egress"].append(
                {
                    "to": [{"podSelector": {"matchLabels": {"app": "identity"}}}],
                    "ports": [{"protocol": "TCP", "port": 8001}],
                }
            )
    resources.extend(
        [
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {
                    "name": "identity",
                    "namespace": NAMESPACE,
                },
                "data": {
                    "server.py": (ROOT / "tests/kubernetes/identity_server.py").read_text(),
                    "keys.json": json.dumps({"keys": [jwk]}),
                },
            },
            {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {
                    "name": "identity",
                    "namespace": NAMESPACE,
                },
                "spec": {
                    "strategy": {"type": "Recreate"},
                    "selector": {"matchLabels": {"app": "identity"}},
                    "template": {
                        "metadata": {
                            "labels": {"app": "identity"},
                            "annotations": {"test-key": jwk["n"]},
                        },
                        "spec": {
                            "containers": [
                                {
                                    "name": "identity",
                                    "image": "python:3.12-slim",
                                    "command": ["python", "/data/server.py"],
                                    "ports": [{"containerPort": 8001}],
                                    "readinessProbe": {"httpGet": {"path": "/keys", "port": 8001}},
                                    "volumeMounts": [{"name": "data", "mountPath": "/data"}],
                                }
                            ],
                            "volumes": [{"name": "data", "configMap": {"name": "identity"}}],
                        },
                    },
                },
            },
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {
                    "name": "identity",
                    "namespace": NAMESPACE,
                },
                "spec": {
                    "selector": {"app": "identity"},
                    "ports": [{"port": 8001, "targetPort": 8001}],
                },
            },
            {
                "apiVersion": "gateway.networking.k8s.io/v1",
                "kind": "Gateway",
                "metadata": {
                    "name": "agentgateway-proxy",
                    "namespace": "agentgateway-system",
                },
                "spec": {
                    "gatewayClassName": "agentgateway",
                    "listeners": [
                        {
                            "name": "http",
                            "protocol": "HTTP",
                            "port": 80,
                            "allowedRoutes": {"namespaces": {"from": "All"}},
                        }
                    ],
                },
            },
        ]
    )
    return resources


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kubeconfig", required=True)
    parser.add_argument("--kind-name", default="airflow-mcp-test")
    args = parser.parse_args()
    env = {**os.environ, "KUBECONFIG": str(Path(args.kubeconfig).resolve())}
    context = subprocess.check_output(["kubectl", "config", "current-context"], env=env, text=True)
    if context.strip() != f"kind-{args.kind_name}":
        raise RuntimeError("Integration tests require the named local kind context")

    def kubectl(*argv, data=None):
        return subprocess.run(["kubectl", *argv], env=env, input=data, text=True, check=True)

    for namespace in [NAMESPACE, "airflow-mcp-example"]:
        kubectl(
            "apply",
            "-f",
            "-",
            data=yaml.safe_dump(
                {
                    "apiVersion": "v1",
                    "kind": "Namespace",
                    "metadata": {"name": namespace},
                }
            ),
        )
    # Validate every production resource against Kubernetes and installed gateway CRDs.
    kubectl("apply", "--dry-run=server", "-k", str(ROOT / "deploy/base"))
    subprocess.run(
        ["kind", "load", "docker-image", "airflow-mcp:local", "--name", args.kind_name],
        env=env,
        check=True,
    )
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key()))
    jwk.update(kid="integration", use="sig", alg="RS256")
    resources = test_resources(jwk)
    fixture = [r for r in resources if r["metadata"]["name"] == "identity"]
    kubectl("apply", "-f", "-", data=yaml.safe_dump_all(fixture))
    kubectl("-n", NAMESPACE, "rollout", "status", "deployment/identity", "--timeout=120s")
    kubectl("apply", "-f", "-", data=yaml.safe_dump_all(r for r in resources if r not in fixture))
    for namespace, deployment in [
        (NAMESPACE, "identity"),
        (NAMESPACE, "airflow-mcp"),
        ("agentgateway-system", "agentgateway-proxy"),
    ]:
        kubectl(
            "-n", namespace, "wait", "--for=create", "deployment/" + deployment, "--timeout=90s"
        )
        kubectl("-n", namespace, "rollout", "status", "deployment/" + deployment, "--timeout=180s")
    kubectl("-n", "agentgateway-system", "rollout", "restart", "deployment/agentgateway-proxy")
    kubectl(
        "-n",
        "agentgateway-system",
        "rollout",
        "status",
        "deployment/agentgateway-proxy",
        "--timeout=90s",
    )
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    forward = subprocess.Popen(
        [
            "kubectl",
            "-n",
            "agentgateway-system",
            "port-forward",
            "svc/agentgateway-proxy",
            f"{port}:80",
        ],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    base = f"http://127.0.0.1:{port}"
    try:
        # Auth rejection may close HTTP/1.1 before draining its request body.
        # Independent probes must not race reuse of that rejected connection.
        with httpx2.Client(
            timeout=10, limits=httpx2.Limits(max_keepalive_connections=0)
        ) as client:
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                try:
                    protected = client.get(base + "/.well-known/oauth-protected-resource/mcp")
                    if protected.status_code == 200:
                        break
                except httpx2.TransportError:
                    pass
                time.sleep(0.2)
            else:
                raise RuntimeError("Gateway discovery did not become ready")
            metadata = protected.json()
            assert metadata["authorization_servers"][0].startswith(base), metadata
            discovery = client.get(base + "/.well-known/oauth-authorization-server/mcp")
            assert discovery.status_code == 200, (discovery.status_code, discovery.text)
            assert discovery.json()["issuer"].startswith(base), discovery.text
            assert client.post(base + "/mcp", json={}).status_code == 401
            claims = dict(
                iss=ISSUER,
                aud="local-test",
                exp=int(time.time()) + 300,
                oid="alice",
                roles=["mcp.admin"],
                scp="mcp_access",
            )

            def token(**changes):
                return jwt.encode(
                    {**claims, **changes}, key, algorithm="RS256", headers={"kid": "integration"}
                )

            denied = client.post(
                base + "/mcp",
                json={},
                headers={
                    "Authorization": "Bearer " + token(roles=[]),
                },
            )
            assert denied.status_code == 403, denied.text
            expired = client.post(
                base + "/mcp",
                json={},
                headers={
                    "Authorization": "Bearer " + token(exp=1),
                },
            )
            assert expired.status_code == 401, expired.text
        import asyncio

        from fastmcp import Client
        from fastmcp.client.transports import StreamableHttpTransport

        async def invoke():
            transport = StreamableHttpTransport(
                base + "/mcp",
                headers={
                    "Authorization": "Bearer " + token(),
                },
            )
            async with Client(transport) as mcp:
                tools = await mcp.list_tools()
                version = next(t.name for t in tools if t.name.endswith("get_version"))
                result = await mcp.call_tool(version, {})
                assert result.structured_content["git_version"] == "alice", result

        asyncio.run(invoke())
        print(
            "PASS: CRD validation, both discovery paths, unauthenticated/expired rejection, "
            "role enforcement, original bearer forwarding, and authenticated MCP invocation"
        )
    finally:
        forward.terminate()
        forward.wait(timeout=15)


if __name__ == "__main__":
    main()
