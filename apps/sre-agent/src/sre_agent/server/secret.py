"""The web <-> sre-agent gRPC shared secret (spec L2-M3-S08 §6.11; D3, D19; D-241; invariant 10).

`hostctl init` mints the file once and compose binds it read-only at a fixed path; `serve` reads it once at start and
stops (exit 1) when it is unset, missing or malformed. `SecretCheck` runs first on every call: exactly one
`authorization` entry equal to `Bearer <secret>`, compared in constant time, else UNAUTHENTICATED with a fixed
detail. The value never appears in an exception, a log or a status, and call metadata is never logged (P02 R6).
"""

import hmac
import os
import re
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Any, Final

import grpc
from grpc import aio

MAX_SECRET_BYTES: Final = 4096
SECRET_SHAPE: Final = re.compile(rb"[\x21-\x7e]{32,1024}")
DENIED: Final = "the shared secret is missing or wrong"
_BEARER: Final = "Bearer "


class SecretError(Exception):
    """The secret file cannot be used; `reason` is secret_unset, secret_missing or secret_malformed."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def secret_path() -> Path | None:
    """SRE_AGENT_SHARED_SECRET_FILE (fixed by compose); None when unset or empty."""
    value = os.environ.get("SRE_AGENT_SHARED_SECRET_FILE", "")
    return Path(value) if value else None


def read_secret(path: Path | None) -> bytes:
    """The secret's bytes, stripped; SecretError naming why not. Never echoes the content."""
    if path is None:
        raise SecretError("secret_unset")
    try:
        with path.open("rb") as fh:
            raw = fh.read(MAX_SECRET_BYTES + 1)
    except OSError:
        raise SecretError("secret_missing") from None
    value = raw.strip()
    if len(raw) > MAX_SECRET_BYTES or SECRET_SHAPE.fullmatch(value) is None:
        raise SecretError("secret_malformed")
    return value


async def _deny_unary(request: object, context: aio.ServicerContext[Any, Any]) -> object:
    await context.abort(grpc.StatusCode.UNAUTHENTICATED, DENIED)


async def _deny_stream(request: object, context: aio.ServicerContext[Any, Any]) -> AsyncIterator[object]:
    await context.abort(grpc.StatusCode.UNAUTHENTICATED, DENIED)
    yield request  # never reached: abort raises; the yield makes this the stream form (§7 F11)


class SecretCheck(aio.ServerInterceptor):
    def __init__(self, secret: bytes) -> None:
        self._secret = secret

    def allowed(self, metadata: tuple[tuple[str, str | bytes], ...] | None) -> bool:
        values = [value for key, value in metadata or () if key == "authorization"]
        if len(values) != 1 or not isinstance(values[0], str) or not values[0].startswith(_BEARER):
            return False
        return hmac.compare_digest(values[0][len(_BEARER) :].encode("utf-8"), self._secret)

    async def intercept_service(
        self,
        continuation: Callable[[grpc.HandlerCallDetails], Awaitable["grpc.RpcMethodHandler[Any, Any] | None"]],
        handler_call_details: grpc.HandlerCallDetails,
    ) -> "grpc.RpcMethodHandler[Any, Any] | None":
        handler = await continuation(handler_call_details)
        if handler is None or self.allowed(handler_call_details.invocation_metadata):
            return handler
        if handler.response_streaming:
            return grpc.unary_stream_rpc_method_handler(
                _deny_stream,
                request_deserializer=handler.request_deserializer,
                response_serializer=handler.response_serializer,
            )
        return grpc.unary_unary_rpc_method_handler(
            _deny_unary,
            request_deserializer=handler.request_deserializer,
            response_serializer=handler.response_serializer,
        )
