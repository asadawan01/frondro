"""The ChatGPT plan's credential record and file, and the per-host `ext_agent_host_id` (spec L2-M3-S04 §6.3; D8-D10).

The record is strict JSON written only through `write_private` (parent 0700, an O_EXCL 0600 temp file, fsync,
os.replace). Its tokens and identity never appear in a repr (`Field(repr=False)`, not SecretStr, which would write
asterisks into the file: G5), and no Pydantic or json error text is ever kept, since it quotes the input (G4).
`SRE_AGENT_CHATGPT_CREDENTIALS_FILE` is read here and only here, by a literal key (rule P).
"""

import json
import os
import re
import uuid
from pathlib import Path
from typing import Annotated, Final, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError, field_validator

from sre_agent.gateway.token import write_private
from sre_agent.llm.plan.endpoints import MAX_CREDENTIAL_BYTES, MAX_TOKEN_CHARS, PLAN_SCOPE, REGISTRATION_CLIENT_ID

CLIENT_ID_PATTERN: Final = r"^[A-Za-z0-9._:-]{1,128}$"
SCOPE_PATTERN: Final = r"^[\x21-\x7e]{1,128}$"
HOST_ID_PATTERN: Final = (
    r"^(urn:uuid:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
    r"|urn:ietf:params:oauth:jwk-thumbprint:[A-Za-z0-9:_-]{1,200}|did:key:[A-Za-z0-9]{1,200})$"
)
MAX_HOST_ID_BYTES: Final = 256
MAX_SCOPES: Final = 64

Token = Annotated[str, StringConstraints(min_length=1, max_length=MAX_TOKEN_CHARS)]
ClientId = Annotated[str, StringConstraints(pattern=CLIENT_ID_PATTERN)]
HostId = Annotated[str, StringConstraints(pattern=HOST_ID_PATTERN)]
Scope = Annotated[str, StringConstraints(pattern=SCOPE_PATTERN)]

CredentialProblem = Literal[
    "too_large", "not_json", "not_a_credential", "no_tokens", "scope_missing", "host_id_malformed"
]
_HOST_ID: Final = re.compile(HOST_ID_PATTERN)


class CredentialError(Exception):
    """The input or file cannot be used; the message is the reason only."""

    def __init__(self, reason: CredentialProblem) -> None:
        super().__init__(reason)
        self.reason: CredentialProblem = reason


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class PlanTokens(_Strict):
    access_token: Token = Field(repr=False)
    refresh_token: Token = Field(repr=False)
    token_type: Literal["Bearer"]  # the response's case-insensitive "bearer", normalised
    scopes: list[Scope] = Field(max_length=MAX_SCOPES)
    issued_at: int  # unix s, when this set was received
    expires_at: int  # issued_at + expires_in
    refresh_expires_at: int  # the latest rotation + 30 days


class PlanCredential(_Strict):
    version: Literal[1]
    issuer: Literal["https://auth.openai.com"]
    client_id: ClientId  # the issued oaiapp_... id, never dynamic_agent_client (D4)
    ext_agent_host_id: HostId = Field(repr=False)  # this host's own (D9); opaque, but never shown (D28)
    subject: str | None = Field(default=None, repr=False, max_length=256)  # None: registration only
    email: str | None = Field(default=None, repr=False, max_length=320)
    id_token: Token | None = Field(default=None, repr=False)  # retained (F9)
    tokens: PlanTokens | None  # None: registration only, or cleared by a terminal refresh error (D12)
    saved_at: int

    @field_validator("client_id")
    @classmethod
    def _issued(cls, value: str) -> str:
        if value == REGISTRATION_CLIENT_ID:
            raise ValueError("the registration entry point is never the issued client id")
        return value


def credentials_path() -> Path | None:
    """The credential file's path, or None when SRE_AGENT_CHATGPT_CREDENTIALS_FILE is unset or empty (D8)."""
    value = os.environ.get("SRE_AGENT_CHATGPT_CREDENTIALS_FILE", "")
    return Path(value) if value else None


def default_credentials_path() -> Path:
    """`auth login`'s default on the operator's PC, outside any repository (D8; F9); nothing else uses it."""
    return Path.home() / ".config" / "sre-agent" / "chatgpt-credentials.json"


def host_id_path(credentials: Path) -> Path:
    return credentials.with_name("chatgpt-host-id")


def lock_path(credentials: Path) -> Path:
    return credentials.with_name(f".{credentials.name}.lock")


def ensure_host_id(path: Path) -> str:
    """This host's ext_agent_host_id: created once as urn:uuid:<uuid4> (0600), never rewritten; a malformed file is
    host_id_malformed, never silently replaced (D9)."""
    try:
        with path.open("rb") as f:
            raw = f.read(MAX_HOST_ID_BYTES + 1)
    except FileNotFoundError:
        value = f"urn:uuid:{uuid.uuid4()}"
        write_private(path, value.encode("ascii"))
        return value
    except OSError:
        raise CredentialError("host_id_malformed") from None
    try:
        text = raw.decode("ascii").strip()
    except UnicodeDecodeError:
        raise CredentialError("host_id_malformed") from None
    if len(raw) > MAX_HOST_ID_BYTES or _HOST_ID.fullmatch(text) is None:
        raise CredentialError("host_id_malformed")
    return text


def read_credential(path: Path) -> PlanCredential | Literal["missing", "malformed"]:
    """The record at `path`; "missing" when absent; "malformed" for anything unusable, with no error text kept."""
    try:
        with path.open("rb") as f:
            raw = f.read(MAX_CREDENTIAL_BYTES + 1)
    except FileNotFoundError:
        return "missing"
    except OSError:
        return "malformed"
    if len(raw) > MAX_CREDENTIAL_BYTES:
        return "malformed"
    try:
        return PlanCredential.model_validate_json(raw)
    except ValidationError:
        return "malformed"


def write_credential(path: Path, cred: PlanCredential) -> None:
    write_private(path, cred.model_dump_json().encode("utf-8"))


def import_credential(path: Path, raw: bytes, *, now: float) -> PlanCredential:
    """`auth import` (D10): validate a copied record, give it this host's own ID, write it 0600. A refusal leaves the
    file untouched and never echoes the input."""
    if len(raw) > MAX_CREDENTIAL_BYTES:
        raise CredentialError("too_large")
    try:
        json.loads(raw)
    except (ValueError, RecursionError):
        raise CredentialError("not_json") from None
    try:
        cred = PlanCredential.model_validate_json(raw)
    except ValidationError:
        raise CredentialError("not_a_credential") from None
    if cred.tokens is None:
        raise CredentialError("no_tokens")
    if PLAN_SCOPE not in cred.tokens.scopes:
        raise CredentialError("scope_missing")
    host_id = ensure_host_id(host_id_path(path))
    final = cred.model_copy(update={"ext_agent_host_id": host_id, "saved_at": int(now)})
    write_credential(path, final)
    return final
