"""Validate Entra access tokens and map immutable identities to existing users."""

from typing import Annotated
from uuid import UUID

import jwt
from pydantic import Field, TypeAdapter

from airflow_mcp_entra.config import EntraSettings

Username = Annotated[str, Field(min_length=1, pattern=r"^\S(?:.*\S)?$")]
Mappings = dict[UUID, dict[UUID, Username]]


class EntraIdentity:
    def __init__(self, settings: EntraSettings) -> None:
        self.settings = settings
        self.mappings = TypeAdapter(Mappings).validate_json(settings.mapping_file.read_text())
        tenant = settings.tenant_id
        self.issuer = f"https://login.microsoftonline.com/{tenant}/v2.0"
        self.keys = jwt.PyJWKClient(
            str(settings.jwks_url)
            if settings.jwks_url
            else f"https://login.microsoftonline.com/{tenant}/discovery/v2.0/keys",
            cache_keys=False,
            timeout=10,
        )

    def username(self, token: str) -> str | None:
        key = self.keys.get_signing_key_from_jwt(token)
        claims = jwt.decode(
            token,
            key.key,
            algorithms=["RS256"],
            issuer=self.issuer,
            audience=self.settings.audience,
            options={"require": ["exp", "iss", "aud", "tid", "oid", "scp", "roles"]},
        )
        try:
            tenant, oid = UUID(claims["tid"]), UUID(claims["oid"])
        except (ValueError, TypeError, AttributeError) as error:
            raise jwt.InvalidTokenError("Invalid immutable identity") from error
        if tenant != self.settings.tenant_id:
            raise jwt.InvalidTokenError("Wrong tenant")
        scope, roles = claims["scp"], claims["roles"]
        if not isinstance(scope, str) or self.settings.required_scope not in scope.split():
            raise jwt.InvalidTokenError("Missing delegated scope")
        if not isinstance(roles, list) or self.settings.required_role not in roles:
            raise jwt.InvalidTokenError("Missing app role")
        return self.mappings.get(tenant, {}).get(oid)
