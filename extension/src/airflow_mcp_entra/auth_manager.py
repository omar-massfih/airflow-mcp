"""FAB token hook preserving Airflow's token issuance and RBAC."""

from functools import cached_property
from typing import Any

import jwt
from airflow.providers.fab.auth_manager.fab_auth_manager import FabAuthManager
from airflow.providers.fab.auth_manager.models import User

from airflow_mcp_entra.config import EntraSettings
from airflow_mcp_entra.identity import EntraIdentity


class EntraFabAuthManager(FabAuthManager):
    @cached_property
    def entra_identity(self) -> EntraIdentity:
        return EntraIdentity(EntraSettings())

    def create_token(self, headers: dict[str, str], body: dict[str, Any]) -> User | None:
        authorization = next(
            (value for key, value in headers.items() if key.lower() == "authorization"), ""
        )
        scheme, _, token = authorization.partition(" ")
        if scheme.lower() != "bearer" or not token.strip():
            return None
        try:
            username = self.entra_identity.username(token)
        except (jwt.InvalidTokenError, jwt.PyJWKClientError):
            return None
        if username is None:
            return None
        user = self.security_manager.find_user(username=username)
        return user if user is not None and user.is_active else None
