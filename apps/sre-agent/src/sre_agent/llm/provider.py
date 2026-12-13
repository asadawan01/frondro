"""The configured provider and the client's readiness (spec L2-M3-S03 §6.6, §6.7; D7, D9, D10; L2-M3-S04 §6.2).

`SRE_LLM_PROVIDER` is read here and only here, by a literal key (rule P; D-235). Unset or empty means the API key; an
unknown value is a configuration error that stops `serve` (D7). Readiness never gates `serve` or `health` (D-238).
"""

import os
from collections.abc import Mapping
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from typing import Final, Literal

ProviderName = Literal["openai_api_key", "chatgpt_plan"]
ReadinessReason = Literal[
    "checking",
    "key_missing",
    "key_malformed",
    "signed_out",
    "credential_malformed",
    "scope_missing",
    "sign_in_required",
    "client_invalid",
    "plan_limit",
    "unauthenticated",
    "forbidden",
    "models_missing",
    "rate_limited",
    "unreachable",
    "server_error",
    "timeout",
]
TRANSIENT: Final[frozenset[str]] = frozenset({"rate_limited", "unreachable", "server_error", "timeout"})
# No request is needed to know these (L2-M3-S04 D27).
LOCAL: Final[frozenset[str]] = frozenset(
    {
        "key_missing",
        "key_malformed",
        "signed_out",
        "credential_malformed",
        "scope_missing",
        "sign_in_required",
        "client_invalid",
    }
)
# Why the ChatGPT plan's credentials cannot be used (L2-M3-S04 §6.2); KeyProblem is the API key's (key.py).
PlanProblem = Literal["signed_out", "credential_malformed", "scope_missing", "sign_in_required", "client_invalid"]


@dataclass(frozen=True)
class Readiness:
    provider: ProviderName
    ready: bool
    reason: ReadinessReason | None  # None when ready
    models: Mapping[str, str]  # role -> model id (S08's RoleModel)
    missing: tuple[str, ...] = ()  # roles whose id is not listed, sorted
    listed: int = 0  # ids the provider listed
    code: str = ""  # the safe provider code behind the reason, e.g. a 403's (L2-M3-S04 D27)


class ProviderConfigError(ValueError):
    """SRE_LLM_PROVIDER names no provider."""


def configured_provider() -> ProviderName:
    """The one read of SRE_LLM_PROVIDER (D9)."""
    value = os.environ.get("SRE_LLM_PROVIDER", "")
    if value == "":
        return "openai_api_key"
    if value == "openai_api_key":
        return "openai_api_key"
    if value == "chatgpt_plan":
        return "chatgpt_plan"
    shown = "".join(c for c in value if c.isprintable())[:64]
    raise ProviderConfigError(
        f'SRE_LLM_PROVIDER is "{shown}"; want openai_api_key or chatgpt_plan (unset or empty means openai_api_key)'
    )


def missing_roles(models: Mapping[str, str], listed: AbstractSet[str]) -> tuple[str, ...]:
    """The roles whose model id the provider did not list, sorted (D10)."""
    return tuple(sorted(role for role, model_id in models.items() if model_id not in listed))
