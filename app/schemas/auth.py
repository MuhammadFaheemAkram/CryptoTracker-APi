"""
Request / response shapes for accounts and login (carried over from FlagKit).

An account is OPTIONAL in CryptoTracker: the market works without one. It is
what keeps your watchlist, portfolio and alerts (Phase 6+) on the server, so
they follow you to a new phone.
"""

import uuid
from typing import Annotated

from pydantic import BaseModel, BeforeValidator, ConfigDict, EmailStr, Field, StringConstraints

from app.schemas.common import CamelModel, UtcDateTime


def normalize_email(value: object) -> object:
    """'  Ali@Example.COM ' -> 'ali@example.com', so emails compare reliably."""
    if isinstance(value, str):
        return value.strip().lower()
    return value


Email = Annotated[EmailStr, BeforeValidator(normalize_email)]
# At least 8, at most 128 characters: a 10 MB "password" would make the
# (deliberately slow) hasher burn CPU, a cheap denial-of-service.
Password = Annotated[str, StringConstraints(min_length=8, max_length=128)]
# 2 to 50 characters.
DisplayName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=2, max_length=50)]


class UserRegister(CamelModel):
    """
    Body of POST /auth/register: name, email and password.

    extra="forbid": unknown fields are rejected (422), never silently ignored.
    """

    model_config = ConfigDict(extra="forbid")

    name: DisplayName = Field(examples=["Sara Ahmed"])
    email: Email = Field(examples=["sara@example.com"])
    password: Password = Field(examples=["a-long-secret-phrase"])


class TokenResponse(BaseModel):
    """
    POST /auth/login and POST /auth/refresh. snake_case (not camelCase)
    because the OAuth2 standard names these fields.
    """

    access_token: str
    token_type: str = "bearer"
    expires_in: int
    refresh_token: str
    refresh_expires_in: int


class RefreshRequest(BaseModel):
    """Body of POST /auth/refresh and POST /auth/logout: {"refresh_token": "..."}."""

    refresh_token: str = Field(min_length=1, max_length=200)


class MeResponse(CamelModel):
    """Your account (GET /me). `email` is private: only you see it."""

    id: uuid.UUID
    email: str
    name: str
    created_at: UtcDateTime


class MeUpdate(CamelModel):
    """PATCH /me: change your display name. (Email and password changes are not in this project yet.)"""

    model_config = ConfigDict(extra="forbid")

    name: DisplayName
