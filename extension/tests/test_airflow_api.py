"""Real FAB /auth/token and Airflow API integration (no mocked auth manager)."""

import json
import os
import socket
import subprocess
import sys
import time

import httpx2
import pytest
from test_identity import OBJECT, TENANT, identity  # noqa: F401

BOB = "33333333-3333-3333-3333-333333333333"
INACTIVE = "44444444-4444-4444-4444-444444444444"


@pytest.fixture
def airflow_api(identity, tmp_path):  # noqa: F811
    validator, sign = identity
    validator.settings.mapping_file.write_text(
        json.dumps(
            {
                TENANT: {
                    OBJECT: "alice",
                    BOB: "bob",
                    INACTIVE: "inactive",
                }
            }
        )
    )
    env = {
        **os.environ,
        "AIRFLOW_HOME": str(tmp_path / "airflow"),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
        "AIRFLOW__CORE__AUTH_MANAGER": "airflow_mcp_entra.auth_manager.EntraFabAuthManager",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{tmp_path}/airflow.db",
        "AIRFLOW__API_AUTH__JWT_SECRET": "local-integration-only-secret-123456789",
        "AIRFLOW_ENTRA_TENANT_ID": TENANT,
        "AIRFLOW_ENTRA_AUDIENCE": "test-api",
        "AIRFLOW_ENTRA_MAPPING_FILE": str(validator.settings.mapping_file),
        "AIRFLOW_ENTRA_JWKS_URL": str(validator.settings.jwks_url),
    }
    log = (tmp_path / "airflow.log").open("w+")

    def cli(*args):
        subprocess.run(
            [sys.executable, "-m", "airflow", *args],
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
            timeout=120,
        )

    cli("db", "migrate")
    for username, role in [("alice", "Admin"), ("bob", "Public"), ("inactive", "Admin")]:
        cli(
            "users",
            "create",
            "--username",
            username,
            "--firstname",
            username,
            "--lastname",
            "Test",
            "--email",
            f"{username}@example.test",
            "--role",
            role,
            "--password",
            "local-test-password",
        )
    subprocess.run(
        [
            sys.executable,
            "-c",
            "from airflow import settings; "
            "from airflow.providers.fab.auth_manager.models import User; "
            's=settings.Session(); u=s.query(User).filter_by(username="inactive").one(); '
            "u.active=False; s.commit(); s.close()",
        ],
        env=env,
        check=True,
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    process = subprocess.Popen(
        [sys.executable, "-m", "airflow", "api-server", "--port", str(port), "--workers", "1"],
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        deadline = time.monotonic() + 90
        with httpx2.Client(timeout=2) as client:
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    log.seek(0)
                    pytest.fail("Airflow exited: " + log.read()[-10000:])
                try:
                    response = client.get(url + "/api/v2/version")
                    if response.status_code in {200, 401, 403}:
                        break
                except httpx2.TransportError:
                    pass
                time.sleep(0.2)
            else:
                log.seek(0)
                pytest.fail("Airflow did not become ready: " + log.read()[-10000:])
            yield client, url, sign
    finally:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
        log.close()


def test_real_fab_exchange_and_rbac(airflow_api):
    client, url, sign = airflow_api
    for oid, api_status in [(OBJECT, 200), (BOB, 403)]:
        response = client.post(
            url + "/auth/token", json={}, headers={"Authorization": "Bearer " + sign(oid=oid)}
        )
        assert response.status_code == 201, response.text
        token = response.json()["access_token"]
        assert token != sign(oid=oid)
        response = client.get(url + "/api/v2/dags", headers={"Authorization": "Bearer " + token})
        assert response.status_code == api_status, response.text
    for claims in [
        {"exp": 1},
        {"aud": "wrong"},
        {"iss": "https://wrong.example"},
        {"tid": BOB},
        {"scp": ""},
        {"roles": []},
        {"oid": INACTIVE},
        {"oid": "55555555-5555-5555-5555-555555555555"},
    ]:
        response = client.post(
            url + "/auth/token", json={}, headers={"Authorization": "Bearer " + sign(**claims)}
        )
        assert response.status_code == 401, response.text
    assert client.post(url + "/auth/token", json={}).status_code == 401
    assert (
        client.post(
            url + "/auth/token", json={"username": "alice", "password": "local-test-password"}
        ).status_code
        == 401
    )
