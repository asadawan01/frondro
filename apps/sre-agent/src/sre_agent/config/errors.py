"""The configuration error model (spec L2-M3-S01 §6.5, D25): every problem names its file, key (or line) and class."""

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Literal

CheckClass = Literal[
    "document",
    "unsafe",
    "duplicate_key",
    "header",
    "unknown_key",
    "schema",
    "name",
    "edges",
    "outcomes",
    "reachability",
    "loops",
    "provider",
    "prompt",
    "turn_router",
    "compile",
    "mcp_tool",  # a playbook names a tool agent.yaml mcp.tools does not configure (spec L2-M3-S02 D4)
]


@dataclass(frozen=True, order=True)
class ConfigError:
    path: str  # posix, as given: "<config-dir>/graph.yaml"
    line: int | None  # 1-based; None when unknown
    key: str  # "" when none (document errors)
    check: CheckClass
    message: str  # names the offending value; there is no secret in the configuration (D10)

    def __str__(self) -> str:
        where = self.path if self.line is None else f"{self.path}:{self.line}"
        key = f"{self.key}: " if self.key else ""
        return f"{where}: {key}[{self.check}] {self.message}"

    def sort_key(self) -> tuple[str, int, str, str, str]:
        """The report order: file, line (unknown first), key, class, message."""
        return (self.path, self.line or 0, self.key, self.check, self.message)


class ConfigInvalid(Exception):
    """The configuration failed a stage; `errors` holds every error of that stage, sorted."""

    def __init__(self, errors: Iterable[ConfigError]) -> None:
        self.errors: tuple[ConfigError, ...] = tuple(sorted(errors, key=ConfigError.sort_key))
        if not self.errors:
            raise ValueError("ConfigInvalid needs at least one error")
        super().__init__(f"{len(self.errors)} configuration error(s)")
