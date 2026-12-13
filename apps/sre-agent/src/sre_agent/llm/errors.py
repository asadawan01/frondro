"""Typed model-call errors (spec L2-M3-S03 §6.2; D22, D16; L2-M3-S04 §6.2, D27).

One exception with a closed reason, so callers branch on `reason`, never on classes. The message is built from the
reason and the HTTP status only: the SDK's exception text carries the server's message (§7 F5), so it is never
logged, raised onward or kept as a cause. The ChatGPT plan's reasons join the same set (L2-M3-S04 D27); a pausing
reason pauses the running turn instead of failing it (D16).
"""

import re
from typing import Final, Literal

ModelErrorReason = Literal[
    # readiness (also ReadinessReason)
    "checking",
    "key_missing",
    "key_malformed",
    "signed_out",
    "credential_malformed",
    "scope_missing",
    "sign_in_required",
    "client_invalid",
    "plan_limit",
    "models_missing",
    "unauthenticated",
    "forbidden",
    "rate_limited",
    "unreachable",
    "server_error",
    "timeout",
    # request
    "bad_request",
    "model_not_found",
    "quota_exceeded",
    "stream_failed",
    "plan_stream_failed",
    "incomplete",
    "refused",
    "output_too_long",
    "invalid_result",
]
RETRYABLE: Final[frozenset[str]] = frozenset(
    {"rate_limited", "server_error", "timeout", "unreachable", "stream_failed"}
)
PAUSING: Final[frozenset[str]] = frozenset({"plan_limit", "plan_stream_failed"})  # the turn pauses (S04 D16)
_CODE: Final = re.compile(r"[a-z0-9_.-]{1,64}")


def safe_code(value: object) -> str:
    """A provider error code kept only when it is a short machine token; anything else becomes ""."""
    return value if isinstance(value, str) and _CODE.fullmatch(value) is not None else ""


class ModelError(Exception):
    """A model call failed. `retryable` once no delta has been shown for the request (D5)."""

    def __init__(
        self,
        reason: ModelErrorReason,
        *,
        status: int = 0,
        code: object = "",
        param: object = "",
        after_output: bool = False,
    ) -> None:
        super().__init__(f"model call failed: {reason}" + (f" (HTTP {status})" if status else ""))
        self.reason: ModelErrorReason = reason
        self.status = status
        self.code = safe_code(code)
        self.param = safe_code(param)  # a 400's error.param, e.g. the plan's unsupported field (S04 D14)
        self.after_output = after_output

    @property
    def retryable(self) -> bool:
        return self.reason in RETRYABLE and not self.after_output

    @property
    def pauses(self) -> bool:
        """The ChatGPT plan's limit or a failed plan stream: the turn pauses, it is never retried (S04 D15, D16)."""
        return self.reason in PAUSING
