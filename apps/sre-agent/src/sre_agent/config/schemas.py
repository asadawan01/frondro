"""The committed JSON Schemas (spec L2-M3-S01 §6.8, D6): one per document kind, under apps/sre-agent/schemas.

They carry shape only (unknown keys refused, the header as `const`, patterns and bounds), so an editor validates as
you type through each YAML's modeline; the model validators and the startup checks are `config validate`'s. A pytest
case keeps the committed files equal, as parsed JSON, to `schema_documents()`.
"""

import json
from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType
from typing import Any, Final

from sre_agent.config.models import AgentConfig, Document, Graph, Hypothesis, Playbook

SCHEMA_DIALECT: Final = "https://json-schema.org/draft/2020-12/schema"
SCHEMA_FILES: Final[Mapping[str, type[Document]]] = MappingProxyType(
    {
        "agent-config.schema.json": AgentConfig,
        "graph.schema.json": Graph,
        "hypothesis.schema.json": Hypothesis,
        "playbook.schema.json": Playbook,
    }
)


def schema_documents() -> dict[str, dict[str, Any]]:
    return {
        name: {"$schema": SCHEMA_DIALECT, **model.model_json_schema(by_alias=True)}
        for name, model in SCHEMA_FILES.items()
    }


def write_schemas(out: Path) -> list[Path]:
    """Write every schema to `out` (created if missing) as UTF-8 with LF; returns the paths written."""
    out.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for name, doc in schema_documents().items():
        path = out / name
        with path.open("w", encoding="utf-8", newline="\n") as fh:
            fh.write(json.dumps(doc, indent=2, ensure_ascii=False) + "\n")
        written.append(path)
    return written
