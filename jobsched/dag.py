"""Graph checks that run before any worker process starts."""

from __future__ import annotations

from collections import deque
from typing import Iterable, Mapping


class CycleError(ValueError):
    def __init__(self, cycle: list[str]):
        self.cycle = cycle
        super().__init__("dependency cycle: " + " -> ".join(cycle))


class MissingDependencyError(ValueError):
    pass


def find_cycle(graph: Mapping[str, Iterable[str]]) -> list[str] | None:
    """Return one cycle as a list of ids (first id repeated at the end), or None.

    Edges point from a job to the jobs it depends on. The search is an
    iterative depth-first search with three colours, so a chain of
    thousands of jobs does not hit Python's recursion limit.
    """
    white, grey, black = 0, 1, 2
    colour = {node: white for node in graph}
    for root in graph:
        if colour[root] != white:
            continue
        path = [root]
        colour[root] = grey
        stack = [iter(graph[root])]
        while stack:
            child = next(stack[-1], None)
            if child is None:
                stack.pop()
                colour[path.pop()] = black
                continue
            if colour.get(child, black) == grey:
                start = path.index(child)
                return path[start:] + [child]
            if colour.get(child, black) == white:
                colour[child] = grey
                path.append(child)
                stack.append(iter(graph[child]))
    return None


def topological_order(graph: Mapping[str, Iterable[str]]) -> list[str]:
    """Kahn's algorithm. Dependencies always come before the jobs that need them."""
    deps = {node: list(dict.fromkeys(ds)) for node, ds in graph.items()}
    for node, ds in deps.items():
        for d in ds:
            if d not in deps:
                raise MissingDependencyError(f"job {node!r} depends on unknown job {d!r}")
    cycle = find_cycle(deps)
    if cycle:
        raise CycleError(cycle)

    remaining = {node: len(ds) for node, ds in deps.items()}
    children: dict[str, list[str]] = {node: [] for node in deps}
    for node, ds in deps.items():
        for d in ds:
            children[d].append(node)
    queue = deque(node for node, n in remaining.items() if n == 0)
    order: list[str] = []
    while queue:
        node = queue.popleft()
        order.append(node)
        for c in children[node]:
            remaining[c] -= 1
            if remaining[c] == 0:
                queue.append(c)
    return order
