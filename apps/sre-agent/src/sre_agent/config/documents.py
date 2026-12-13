"""Reading one configuration document safely and strictly (spec L2-M3-S01 D22, D24, D25; §6.2; §6.5 stage 1).

A file is read as bytes, decoded `utf-8-sig` and given LF line endings. Then two passes, and nothing else constructs
an object: (1) `yaml.compose` builds a node tree without constructing anything, and a walker refuses duplicate keys
and every tag `yaml.SafeLoader` does not construct (Python tags, custom tags, the merge key `<<`); (2) `yaml.safe_load`
builds the data. The header is checked on the raw mapping, and only a document whose header is right is validated
against its model. Every error carries the file and the key the input spelled, with the line from the node tree.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

import yaml
from pydantic import ValidationError

from sre_agent.config.errors import CheckClass, ConfigError
from sre_agent.config.models import API_VERSION, Document

Seg = str | int
Loc = tuple[Seg, ...]

# The tags yaml.SafeLoader constructs; `tag:yaml.org,2002:merge` is not one of them (measured, spec §7).
SAFE_TAGS: Final = frozenset(tag for tag in yaml.SafeLoader.yaml_constructors if tag is not None)


@dataclass(frozen=True)
class Located:
    line: int  # 1-based
    key: str  # the key path as the input spelled it: "subgraphs.investigation.nodes[3].uses"


def _join(key: str, seg: Seg) -> str:
    if isinstance(seg, int):
        return f"{key}[{seg}]"
    return f"{key}.{seg}" if key else seg


@dataclass(frozen=True)
class Doc[M: Document]:
    """A validated document: its display path, its model, and where each key path sits in the file."""

    path: str
    model: M
    locations: Mapping[Loc, Located]

    def locate(self, loc: Loc) -> Located:
        """The line and spelled key of `loc`; for a key the file lacks, its nearest ancestor's line."""
        return _locate(self.locations, loc)

    def error(self, loc: Loc, check: CheckClass, message: str) -> ConfigError:
        at = self.locate(loc)
        return ConfigError(self.path, at.line, at.key, check, message)


def _locate(locations: Mapping[Loc, Located], loc: Loc) -> Located:
    for n in range(len(loc), -1, -1):
        hit = locations.get(loc[:n])
        if hit is not None:
            key = hit.key
            for seg in loc[n:]:
                key = _join(key, seg)
            return Located(hit.line, key)
    return Located(1, "")  # unreachable: the root is always located


def _line(node: yaml.Node) -> int:
    return int(node.start_mark.line) + 1


def _norm(key: object) -> Seg:
    """A mapping key as Pydantic's `loc` shows it (a bool key appears as an int, spec §7)."""
    if isinstance(key, bool):
        return int(key)
    if isinstance(key, int | str):
        return key
    return str(key)


def _short(value: object) -> str:
    text = repr(value)
    return text if len(text) <= 60 else text[:57] + "..."


def _walk_tree(root: yaml.Node) -> list[tuple[str, int, CheckClass, str]]:
    """Pass 1 over the composed tree: unsafe tags and duplicate keys, with the spelled key and line of each."""
    problems: list[tuple[str, int, CheckClass, str]] = []
    visited: set[int] = set()  # a recursive alias must not loop the walk

    def visit(node: yaml.Node, key: str) -> None:
        if id(node) in visited:
            return
        visited.add(id(node))
        if node.tag not in SAFE_TAGS:
            problems.append((key, _line(node), "unsafe", f"tag {node.tag!r} is refused: only safe YAML is read"))
            return
        if isinstance(node, yaml.MappingNode):
            seen: set[str] = set()
            for key_node, value_node in node.value:
                if not isinstance(key_node, yaml.ScalarNode):
                    problems.append((key, _line(key_node), "schema", "a mapping key must be a plain scalar"))
                    continue
                spelled = str(key_node.value)
                child = _join(key, spelled)
                if key_node.tag not in SAFE_TAGS:
                    problems.append(
                        (child, _line(key_node), "unsafe", f"tag {key_node.tag!r} is refused: only safe YAML is read")
                    )
                    continue
                if spelled in seen:
                    problems.append((child, _line(key_node), "duplicate_key", f"key {spelled!r} occurs twice"))
                seen.add(spelled)
                visit(value_node, child)
        elif isinstance(node, yaml.SequenceNode):
            for i, item in enumerate(node.value):
                visit(item, _join(key, i))

    visit(root, "")
    return problems


def _locations(root: yaml.Node, data: object) -> dict[Loc, Located]:
    """Pass 2: the tree beside the constructed data, so each Pydantic `loc` finds its spelled key and line."""
    out: dict[Loc, Located] = {(): Located(_line(root), "")}
    visited: set[int] = set()

    def visit(node: yaml.Node, value: object, loc: Loc, key: str) -> None:
        if id(node) in visited:
            return
        visited.add(id(node))
        if isinstance(node, yaml.MappingNode) and isinstance(value, dict) and len(node.value) == len(value):
            for (key_node, value_node), (k, v) in zip(node.value, value.items(), strict=True):
                sub, child = (*loc, _norm(k)), _join(key, str(key_node.value))
                out[sub] = Located(_line(key_node), child)
                visit(value_node, v, sub, child)
        elif isinstance(node, yaml.SequenceNode) and isinstance(value, list) and len(node.value) == len(value):
            for i, (item, v) in enumerate(zip(node.value, value, strict=True)):
                sub, child = (*loc, i), _join(key, i)
                out[sub] = Located(_line(item), child)
                visit(item, v, sub, child)

    visit(root, data, (), "")
    return out


def _parse_error(path: str, exc: yaml.YAMLError) -> ConfigError:
    if isinstance(exc, yaml.MarkedYAMLError):
        mark = exc.problem_mark or exc.context_mark
        line = None if mark is None else mark.line + 1
        context = f"{exc.context}: " if exc.context else ""
        return ConfigError(path, line, "", "document", f"YAML does not parse: {context}{exc.problem}")
    first = str(exc).splitlines()[0] if str(exc) else type(exc).__name__
    return ConfigError(path, None, "", "document", f"YAML does not parse: {first}")


def _pydantic_errors(path: str, locations: Mapping[Loc, Located], exc: ValidationError) -> list[ConfigError]:
    errors: list[ConfigError] = []
    for err in exc.errors(include_url=False):
        loc: Loc = tuple(err["loc"])
        suffix = ""
        if loc and loc[-1] == "[key]":
            loc, suffix = loc[:-1], " (key)"
        at = _locate(locations, loc)
        kind = err["type"]
        if kind == "extra_forbidden":
            errors.append(ConfigError(path, at.line, at.key + suffix, "unknown_key", "unknown key"))
            continue
        message = str(err["msg"]).removeprefix("Value error, ")
        value = err.get("input")
        if kind != "missing" and not isinstance(value, dict | list):
            message = f"{message}, got {_short(value)}"
        errors.append(ConfigError(path, at.line, at.key + suffix, "schema", message))
    return errors


def read_document[M: Document](path: Path, kind: str, model: type[M]) -> tuple[Doc[M] | None, list[ConfigError]]:
    """Stage 1 for one file: a Doc when it is clean, else None and its errors (document, unsafe, duplicate_key,
    header, unknown_key, schema). `kind` is the kind the file's location expects."""
    shown = path.as_posix()
    if not path.exists():
        return None, [ConfigError(shown, None, "", "document", "file not found")]
    if not path.is_file():
        return None, [ConfigError(shown, None, "", "document", "not a regular file")]
    raw = path.read_bytes()
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        line = raw[: exc.start].count(b"\n") + 1
        return None, [ConfigError(shown, line, "", "document", f"not UTF-8 (byte offset {exc.start})")]
    text = text.replace("\r\n", "\n").replace("\r", "\n")

    try:
        trees = list(yaml.compose_all(text, Loader=yaml.SafeLoader))
    except yaml.YAMLError as exc:
        return None, [_parse_error(shown, exc)]
    if not trees:
        return None, [ConfigError(shown, None, "", "document", "the file holds no YAML document")]
    if len(trees) > 1:
        message = f"the file holds {len(trees)} YAML documents; exactly one is allowed"
        return None, [ConfigError(shown, _line(trees[1]), "", "document", message)]
    root = trees[0]
    if not isinstance(root, yaml.MappingNode):
        return None, [ConfigError(shown, _line(root), "", "document", "the document is not a mapping")]

    problems = _walk_tree(root)
    if problems:
        return None, [ConfigError(shown, line, key, check, message) for key, line, check, message in problems]

    try:
        data: Any = yaml.safe_load(text)
    except yaml.YAMLError as exc:  # a safe tag that cannot construct its value, e.g. `!!int abc`
        return None, [_parse_error(shown, exc)]
    if not isinstance(data, dict):
        return None, [ConfigError(shown, _line(root), "", "document", "the document is not a mapping")]
    locations = _locations(root, data)

    header: list[ConfigError] = []
    for field, expected in (("apiVersion", API_VERSION), ("kind", kind)):
        at = _locate(locations, (field,))
        if field not in data:
            header.append(ConfigError(shown, at.line, at.key, "header", f"missing; expected {expected!r}"))
        elif data[field] != expected:
            message = f"expected {expected!r}, got {_short(data[field])}"
            header.append(ConfigError(shown, at.line, at.key, "header", message))
    if header:
        return None, header

    try:
        validated = model.model_validate(data)
    except ValidationError as exc:
        return None, _pydantic_errors(shown, locations, exc)
    return Doc(shown, validated, locations), []
