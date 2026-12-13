"""The provider status and the pause value (spec L2-M3-S04 §6.10; D16, D20).

`provider_status` maps the client's readiness onto the five existing `ProviderState`s for both providers, with the
closed reason (and a kept safe code) in `detail`, never provider text; S08 wraps it in `GetProviderStatusResponse`.
`paused` builds the `Paused` value S08 appends when a pausing ModelError reaches the turn. No reset time is ever
inferred (F13), so `resume_after_unix_nano` is always 0.
"""

from collections.abc import Mapping
from typing import Final

from observability.sre.v1 import investigator_pb2 as pb
from sre_agent.llm.errors import ModelError
from sre_agent.llm.provider import TRANSIENT, Readiness, ReadinessReason

_STATES: Final[Mapping[ReadinessReason, "pb.ProviderState.ValueType"]] = {
    "plan_limit": pb.PROVIDER_STATE_PAUSED,
    "sign_in_required": pb.PROVIDER_STATE_SIGN_IN_REQUIRED,
    "signed_out": pb.PROVIDER_STATE_SIGN_IN_REQUIRED,
    "credential_malformed": pb.PROVIDER_STATE_SIGN_IN_REQUIRED,
    "scope_missing": pb.PROVIDER_STATE_SIGN_IN_REQUIRED,
    "forbidden": pb.PROVIDER_STATE_FORBIDDEN,
}  # every other reason is UNAVAILABLE


def _detail(reason: str, code: str) -> str:
    return reason + (f": {code}" if code else "")


def provider_status(readiness: Readiness, last: ModelError | None, sign_in_expires_at: int) -> pb.ProviderStatus:
    plan = readiness.provider == "chatgpt_plan"
    if readiness.ready:
        if last is not None and last.reason in TRANSIENT:
            state, detail = pb.PROVIDER_STATE_UNAVAILABLE, _detail(last.reason, last.code)
        else:
            state, detail = pb.PROVIDER_STATE_READY, ""
    else:
        reason = readiness.reason or "checking"
        state = _STATES.get(reason, pb.PROVIDER_STATE_UNAVAILABLE)
        if reason == "models_missing" and readiness.missing:
            detail = f"{reason}: {', '.join(readiness.missing)}"
        else:
            detail = _detail(reason, readiness.code)
    return pb.ProviderStatus(
        provider=pb.PROVIDER_CHATGPT_PLAN if plan else pb.PROVIDER_OPENAI_API_KEY,
        state=state,
        models=[pb.RoleModel(role=role, model_id=model) for role, model in sorted(readiness.models.items())],
        sign_in_expires_unix_nano=sign_in_expires_at * 10**9 if plan else 0,
        resume_after_unix_nano=0,
        detail=detail,
    )


def paused(exc: ModelError) -> pb.Paused | None:
    """The Paused value for a pausing ModelError (plan_limit or plan_stream_failed); None for any other."""
    if not exc.pauses:
        return None
    return pb.Paused(reason=pb.PAUSE_REASON_PLAN, detail=_detail(exc.reason, exc.code), resume_after_unix_nano=0)
