"""Read the simplified dbt manifest and answer the questions DbtDagExtended asks.

Pure Python (no Airflow import), so it is unit-tested on the host.

Vocabulary:
- A dbt node is *owned* by the Airflow DAG named in its `dag_id:<dag>` tag.
- Every owned model/seed becomes one Cosmos task: `<name>_<resource_type>_build`
  (TestBehavior.BUILD naming in Cosmos 1.15, e.g. `fct_bookings_model_build`).
- A *cross-DAG ref* is a node that depends on a model/seed owned by another DAG.
- A *source dependency* is a node that reads a dbt source (a bronze table).
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

DAG_TAG_PREFIX = "dag_id:"
BUILDABLE = {"model", "seed"}


@dataclass(frozen=True)
class Node:
    unique_id: str
    name: str
    resource_type: str
    dag_id: str | None
    depends_on: tuple[str, ...]
    source_key: str | None = None  # "product.bookings" for sources

    @property
    def task_id(self) -> str:
        """The Cosmos task that builds this node (TestBehavior.BUILD naming)."""
        return f"{self.name}_{self.resource_type}_build"


@dataclass(frozen=True)
class CrossDagRef:
    upstream_dag_id: str
    upstream_task_id: str
    consumers: tuple[str, ...]  # task ids in this DAG that must wait


@dataclass(frozen=True)
class SourceDependency:
    source_key: str
    consumers: tuple[str, ...]


def _dag_id(tags: list[str]) -> str | None:
    owners = [t.removeprefix(DAG_TAG_PREFIX) for t in tags if t.startswith(DAG_TAG_PREFIX)]
    if len(owners) > 1:
        raise ValueError(f"A node can belong to one DAG only, got {owners}")
    return owners[0] if owners else None


class Manifest:
    def __init__(self, data: dict):
        self.project_name: str = data["metadata"]["project_name"]
        self.nodes: dict[str, Node] = {}
        for uid, raw in data["nodes"].items():
            self.nodes[uid] = Node(
                unique_id=uid,
                name=raw["name"],
                resource_type=raw["resource_type"],
                dag_id=_dag_id(raw.get("tags", [])),
                depends_on=tuple(raw.get("depends_on", {}).get("nodes", [])),
            )
        for uid, raw in data["sources"].items():
            self.nodes[uid] = Node(
                unique_id=uid,
                name=raw["name"],
                resource_type="source",
                dag_id=None,
                depends_on=(),
                source_key=f"{raw['source_name']}.{raw['name']}",
            )

    @classmethod
    def load(cls, path: Path) -> Manifest:
        return cls(json.loads(Path(path).read_text()))

    def dag_ids(self) -> list[str]:
        return sorted({n.dag_id for n in self.nodes.values() if n.dag_id and self._buildable(n)})

    def owned(self, dag_id: str) -> list[Node]:
        return sorted(
            (n for n in self.nodes.values() if n.dag_id == dag_id and self._buildable(n)),
            key=lambda n: n.name,
        )

    def untagged(self) -> list[Node]:
        """Buildable nodes no DAG owns: they would never run in Airflow."""
        return [n for n in self.nodes.values() if self._buildable(n) and n.dag_id is None]

    def source_dependencies(self, dag_id: str) -> list[SourceDependency]:
        consumers: dict[str, set[str]] = {}
        for node in self.owned(dag_id):
            for parent_id in node.depends_on:
                parent = self.nodes[parent_id]
                if parent.resource_type == "source":
                    consumers.setdefault(parent.source_key, set()).add(node.task_id)
        return [SourceDependency(k, tuple(sorted(v))) for k, v in sorted(consumers.items())]

    def cross_dag_refs(self, dag_id: str) -> list[CrossDagRef]:
        """One entry per upstream task (deduplicated), with every local task that needs it."""
        consumers: dict[tuple[str, str], set[str]] = {}
        for node in self.owned(dag_id):
            for parent_id in node.depends_on:
                parent = self.nodes[parent_id]
                if self._buildable(parent) and parent.dag_id and parent.dag_id != dag_id:
                    key = (parent.dag_id, parent.task_id)
                    consumers.setdefault(key, set()).add(node.task_id)
        return [
            CrossDagRef(dag, task, tuple(sorted(tasks)))
            for (dag, task), tasks in sorted(consumers.items())
        ]

    def sources_read(self, dag_id: str) -> list[str]:
        """Source keys read by this DAG's models (the bronze tables to maintain)."""
        return [dep.source_key for dep in self.source_dependencies(dag_id)]

    @staticmethod
    def _buildable(node: Node) -> bool:
        return node.resource_type in BUILDABLE
