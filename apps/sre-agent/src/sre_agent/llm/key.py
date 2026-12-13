"""The OpenAI API key (spec L2-M3-S03 §6.7; D8, D16).

A `0600` file on the agent's own volume, written by `sre-agent llm set-key`, wins over `OPENAI_API_KEY`; a malformed
file is `key_malformed`, never a silent fallback. `OPENAI_API_KEY_FILE` and `OPENAI_API_KEY` are read here and only
here, by literal keys (rule P). The key never appears in a repr, an exception message or a log line, and a new key
takes effect at the next restart.
"""

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, Literal

from sre_agent.gateway.token import write_private

MAX_KEY_BYTES: Final = 4096
_SHAPE: Final = re.compile(r"[\x21-\x7e]{20,512}")  # printable ASCII, no whitespace; no prefix (formats vary)

KeySource = Literal["file", "environment"]
KeyProblem = Literal["key_missing", "key_malformed"]


class ApiKeyError(Exception):
    """The key cannot be used; the message is the reason only."""

    def __init__(self, reason: KeyProblem) -> None:
        super().__init__(reason)
        self.reason: KeyProblem = reason


@dataclass(frozen=True)
class ApiKey:
    value: str = field(repr=False)
    source: KeySource


def key_file_path() -> Path | None:
    """The key file's path, or None when OPENAI_API_KEY_FILE is unset or empty."""
    value = os.environ.get("OPENAI_API_KEY_FILE", "")
    return Path(value) if value else None


def validate_key(raw: bytes) -> str:
    """The key in `raw`, stripped, or ApiKeyError: empty is key_missing; over 4 KiB, not UTF-8 or misshapen is
    key_malformed."""
    if len(raw) > MAX_KEY_BYTES:
        raise ApiKeyError("key_malformed")
    try:
        text = raw.decode("utf-8").strip()
    except UnicodeDecodeError:
        raise ApiKeyError("key_malformed") from None
    if not text:
        raise ApiKeyError("key_missing")
    if _SHAPE.fullmatch(text) is None:
        raise ApiKeyError("key_malformed")
    return text


def _check(raw: bytes, source: KeySource) -> ApiKey | KeyProblem:
    try:
        return ApiKey(validate_key(raw), source)
    except ApiKeyError as exc:
        return exc.reason


def resolve_key() -> ApiKey | KeyProblem:
    """The file when it exists and is non-empty, else the environment, else key_missing (D8)."""
    path = key_file_path()
    if path is not None:
        try:
            with path.open("rb") as f:
                raw = f.read(MAX_KEY_BYTES + 1)
        except FileNotFoundError:
            raw = b""
        except OSError:
            return "key_malformed"
        if raw.strip():
            return _check(raw, "file")
    return _check(os.environ.get("OPENAI_API_KEY", "").encode("utf-8"), "environment")


def write_key(path: Path, raw: bytes) -> None:
    """Validate, then write atomically with mode 0600; a bad input raises ApiKeyError and leaves the file untouched."""
    write_private(path, validate_key(raw).encode("ascii"))
