"""Target-agnostic logical-plan IR for medallion data pipelines.

This module is strictly framework- and emitter-agnostic: it knows nothing about
SQL dialects, dbt, or materialization backends. Emitters read ``role``,
``fanout()``, and ``topological_order()`` to package nodes deterministically.
"""

from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from enum import Enum


class NodeRole(str, Enum):
    """Layered role of a node within a medallion pipeline plan."""

    SOURCE = "source"
    INGESTED = "ingested"
    GOLD = "gold"
    INTERMEDIATE = "intermediate"


@dataclass(frozen=True)
class LogicalEdge:
    """A static producer -> consumer dependency edge."""

    producer: str
    consumer: str


@dataclass
class PlanNode:
    """One node in a :class:`LogicalPlan`."""

    node_id: str
    role: NodeRole
    physical_names: set[str] = field(default_factory=set)
    depends_on: set[str] = field(default_factory=set)
    external: bool = False
    expensive: bool = False


@dataclass
class LogicalPlan:
    """Complete dependency graph keyed by ``node_id``."""

    nodes: dict[str, PlanNode] = field(default_factory=dict)

    def add(self, node: PlanNode) -> PlanNode:
        """Insert *node*, merging metadata if ``node_id`` already exists."""
        existing = self.nodes.get(node.node_id)
        if existing is None:
            self.nodes[node.node_id] = node
            return node
        existing.physical_names |= node.physical_names
        existing.depends_on |= node.depends_on
        existing.external = existing.external or node.external
        existing.expensive = existing.expensive or node.expensive
        return existing

    def edges(self) -> list[LogicalEdge]:
        """Return all producer -> consumer edges sorted deterministically."""
        out = [
            LogicalEdge(producer=producer, consumer=consumer.node_id)
            for consumer in self.nodes.values()
            for producer in consumer.depends_on
        ]
        out.sort(key=lambda edge: (edge.producer, edge.consumer))
        return out

    def fanout(self, node_id: str) -> int:
        """Return the number of distinct consumers depending on *node_id*."""
        return sum(1 for node in self.nodes.values() if node_id in node.depends_on)

    def detect_cycle(self) -> list[str] | None:
        """Return an ordered cycle ring if cyclic, or ``None`` when acyclic."""
        white, grey, black = 0, 1, 2
        color: dict[str, int] = {nid: white for nid in self.nodes}
        stack: list[str] = []

        def visit(nid: str) -> list[str] | None:
            color[nid] = grey
            stack.append(nid)
            for producer in sorted(self.nodes[nid].depends_on):
                if producer not in self.nodes:
                    continue
                if color[producer] == grey:
                    idx = stack.index(producer)
                    return [*stack[idx:], producer]
                if color[producer] == white:
                    found = visit(producer)
                    if found is not None:
                        return found
            stack.pop()
            color[nid] = black
            return None

        for nid in sorted(self.nodes):
            if color[nid] == white:
                found = visit(nid)
                if found is not None:
                    return found
        return None

    def topological_order(self) -> list[str]:
        """Return node ids in deterministic producer-before-consumer order."""
        cycle = self.detect_cycle()
        if cycle is not None:
            ring = " -> ".join(cycle)
            msg = f"cycle detected in logical plan: {ring}"
            raise ValueError(msg)

        in_degree: dict[str, int] = {
            nid: sum(1 for dep in node.depends_on if dep in self.nodes)
            for nid, node in self.nodes.items()
        }
        consumers: dict[str, list[str]] = {nid: [] for nid in self.nodes}
        for nid, node in self.nodes.items():
            for dep in node.depends_on:
                if dep in consumers:
                    consumers[dep].append(nid)

        heap: list[str] = [nid for nid, deg in in_degree.items() if deg == 0]
        heapq.heapify(heap)
        ordered: list[str] = []
        while heap:
            nid = heapq.heappop(heap)
            ordered.append(nid)
            for consumer in sorted(consumers[nid]):
                in_degree[consumer] -= 1
                if in_degree[consumer] == 0:
                    heapq.heappush(heap, consumer)
        return ordered


__all__ = [
    "LogicalEdge",
    "LogicalPlan",
    "NodeRole",
    "PlanNode",
]
