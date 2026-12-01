import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import UUID

import jwt
import pytest
from airflow_mcp_entra.config import EntraSettings
from airflow_mcp_entra.identity import EntraIdentity
from cryptography.hazmat.primitives.asymmetric import rsa

TENANT = "11111111-1111-1111-1111-111111111111"
OBJECT = "22222222-2222-2222-2222-222222222222"


@pytest.fixture
def identity(tmp_path):
    private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(private.public_key()))
    jwk.update(kid="test-key", use="sig", alg="RS256")

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = json.dumps({"keys": [jwk]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    path = tmp_path / "mappings.json"
    path.write_text(json.dumps({TENANT: {OBJECT: "alice"}}))
    settings = EntraSettings(
        tenant_id=UUID(TENANT),
        audience="test-api",
        mapping_file=path,
        jwks_url=f"http://127.0.0.1:{server.server_port}/keys",
    )
    validator = EntraIdentity(settings)

    def sign(omit=(), **changes):
        claims = dict(
            exp=int(time.time()) + 300,
            iss=f"https://login.microsoftonline.com/{TENANT}/v2.0",
            aud="test-api",
            tid=TENANT,
            oid=OBJECT,
            scp="mcp_access",
            roles=["mcp.admin"],
        )
        claims.update(changes)
        for name in omit:
            claims.pop(name)
        return jwt.encode(claims, private, algorithm="RS256", headers={"kid": "test-key"})

    yield validator, sign
    server.shutdown()
    server.server_close()
    thread.join()


def test_verified_identity(identity):
    validator, sign = identity
    assert validator.username(sign()) == "alice"
    assert validator.username(sign(oid="33333333-3333-3333-3333-333333333333")) is None


@pytest.mark.parametrize(
    "claims",
    [
        {"exp": 1},
        {"iss": "https://attacker.example"},
        {"aud": "wrong"},
        {"tid": "33333333-3333-3333-3333-333333333333"},
        {"scp": ""},
        {"scp": "mcp_access_extra"},
        {"roles": []},
        {"roles": "mcp.admin"},
        {"oid": "not-a-uuid"},
        {"nbf": 9999999999},
    ],
)
def test_reject_claims(identity, claims):
    validator, sign = identity
    with pytest.raises(jwt.InvalidTokenError):
        validator.username(sign(**claims))


def test_reject_signature(identity):
    validator, sign = identity
    token = sign()
    head, payload, signature = token.split(".")
    tampered = ".".join([head, payload, ("A" if signature[0] != "A" else "B") + signature[1:]])
    with pytest.raises(jwt.InvalidTokenError):
        validator.username(tampered)


@pytest.mark.parametrize("claim", ["exp", "iss", "aud", "tid", "oid", "scp", "roles"])
def test_reject_missing_claim(identity, claim):
    validator, sign = identity
    with pytest.raises(jwt.InvalidTokenError):
        validator.username(sign(omit=[claim]))
