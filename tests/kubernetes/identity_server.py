"""Local test JWKS and Airflow stub; never installed in the product image."""

import base64
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


class Handler(BaseHTTPRequestHandler):
    def send_json(self, status, body):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def do_GET(self):
        if self.path.startswith("/keys"):
            self.send_json(200, json.loads(Path("/data/keys.json").read_text()))
        elif self.path == "/api/v2/version":
            # Echo only the test identity, proving exchange + backend credential forwarding.
            if self.headers.get("Authorization") == "Bearer airflow-alice":
                self.send_json(200, {"version": "3.3.2", "git_version": "alice"})
            else:
                self.send_json(403, {"detail": "permission denied"})
        else:
            self.send_json(404, {"detail": "not found"})

    def do_POST(self):
        if self.path == "/auth/token":
            authorization = self.headers.get("Authorization", "")
            try:
                payload = authorization.split(".")[1]
                claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
            except (IndexError, ValueError):
                self.send_json(401, {"detail": "missing original test bearer token"})
                return
            self.send_json(201, {"access_token": "airflow-" + claims["oid"]})
        else:
            self.send_json(404, {"detail": "not found"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8001), Handler).serve_forever()
