"""The `sre-agent` user's MCP token file (spec L2-M3-S02 §6.8; D2).

The token is a `0600` file on the agent's own volume, written by `sre-agent mcp set-token`. Its path comes from
`SRE_AGENT_MCP_TOKEN_FILE`, read here and only here, by a literal key (rule P; S01 D10). The token never appears in an
exception message or a log line.
"""

import os
import re
import secrets
from pathlib import Path
from typing import Final, Literal

MAX_TOKEN_BYTES: Final = 4096
_SHAPE: Final = re.compile(r"obs_mcp_[A-Za-z0-9_-]{43}")  # bearer.go:105-118

TokenProblem = Literal["token_missing", "token_malformed"]


class TokenError(Exception):
    """The token cannot be used; `reason` is a readiness reason and the message never holds the token."""

    def __init__(self, reason: TokenProblem) -> None:
        super().__init__(reason)
        self.reason: TokenProblem = reason


def token_path() -> Path | None:
    """The token file's path, or None when the key is unset or empty."""
    value = os.environ.get("SRE_AGENT_MCP_TOKEN_FILE", "")
    return Path(value) if value else None


def validate_token(raw: bytes) -> str:
    """The token in `raw` (surrounding whitespace stripped), or TokenError: empty → missing, else malformed."""
    if len(raw) > MAX_TOKEN_BYTES:
        raise TokenError("token_malformed")
    try:
        text = raw.decode("utf-8").strip()
    except UnicodeDecodeError:
        raise TokenError("token_malformed") from None
    if not text:
        raise TokenError("token_missing")
    if _SHAPE.fullmatch(text) is None:
        raise TokenError("token_malformed")
    return text


def read_token(path: Path | None) -> str:
    """Read and validate the token file: unset, missing or empty → token_missing; any other content → malformed."""
    if path is None:
        raise TokenError("token_missing")
    try:
        with path.open("rb") as f:
            raw = f.read(MAX_TOKEN_BYTES + 1)
    except FileNotFoundError:
        raise TokenError("token_missing") from None
    except OSError:
        raise TokenError("token_malformed") from None
    return validate_token(raw)


def write_token(path: Path, raw: bytes) -> None:
    """Validate, then write atomically with mode 0600 (parent created 0700); a bad input leaves the file untouched."""
    write_private(path, validate_token(raw).encode("ascii"))


def write_private(path: Path, data: bytes) -> None:
    """Write `data` atomically with mode 0600, the parent created 0700 (also the OpenAI key file, L2-M3-S03 D8)."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{secrets.token_hex(4)}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0), 0o600)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
