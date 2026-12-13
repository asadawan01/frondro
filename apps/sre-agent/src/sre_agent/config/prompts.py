"""Prompt templates and their hashes (spec L2-M3-S01 §6.7, D7, D23).

Templates render in Jinja2's ImmutableSandboxedEnvironment with StrictUndefined, no autoescape and no loader: a
template is compiled from exactly the text that was hashed, and one that includes, imports or extends another is
refused at load, so a prompt's hash covers everything it renders.

Context discipline (for L2-M3-S03, S06, S07, S09): template context carries trusted values only (configuration, ids,
counts, the operator's question framed by the template). MCP-derived text never enters a template; it goes to the
model as a quoted data block in the request input (L2_DESIGN.md §6.9).
"""

import hashlib
from collections.abc import Mapping
from types import MappingProxyType
from typing import Self

from jinja2 import StrictUndefined, Template, TemplateError, TemplateSyntaxError, meta
from jinja2.sandbox import ImmutableSandboxedEnvironment


def prompt_hash(text: str) -> str:
    """`sha256:<hex>` of the prompt's text, which is already LF (read in universal-newline mode)."""
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()


class PromptRenderError(RuntimeError):
    """A render failed: an undefined variable, a sandbox refusal or another template error (chained)."""


class PromptSourceError(ValueError):
    """A prompt's source cannot be used: a syntax error, or a reference to another template."""


def prompt_environment() -> ImmutableSandboxedEnvironment:
    return ImmutableSandboxedEnvironment(undefined=StrictUndefined, autoescape=False, keep_trailing_newline=True)


def parse_prompt(env: ImmutableSandboxedEnvironment, text: str) -> Template:
    """Compile one prompt's text; PromptSourceError on a syntax error or an include, import or extends."""
    try:
        ast = env.parse(text)
    except TemplateSyntaxError as exc:
        raise PromptSourceError(f"template syntax error at line {exc.lineno}: {exc.message}") from exc
    referenced = sorted(str(name) for name in meta.find_referenced_templates(ast))
    if referenced:
        raise PromptSourceError(f"a prompt must not include, import or extend another template ({referenced})")
    return env.from_string(text)


class Prompts:
    """The prompts the graph references, by file name."""

    def __init__(self, templates: Mapping[str, Template], hashes: Mapping[str, str]) -> None:
        self._templates = MappingProxyType(dict(templates))
        self._hashes = MappingProxyType(dict(hashes))

    @classmethod
    def from_sources(cls, sources: Mapping[str, str]) -> Self:
        """Build from file name -> LF text; raises PromptSourceError for the first unusable source."""
        env = prompt_environment()
        templates = {name: parse_prompt(env, text) for name, text in sources.items()}
        return cls(templates, {name: prompt_hash(text) for name, text in sources.items()})

    def names(self) -> frozenset[str]:
        return frozenset(self._templates)

    def hash(self, name: str) -> str:
        return self._hashes[name]

    def render(self, name: str, /, **context: object) -> str:
        try:
            return self._templates[name].render(**context)
        except TemplateError as exc:
            raise PromptRenderError(f"prompt {name}: {exc}") from exc
