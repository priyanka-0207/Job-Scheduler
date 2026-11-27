import time

import pytest
from _testjobs import echo

from jobsched import CycleError, Job, MissingDependencyError, Scheduler, find_cycle, topological_order


def test_three_node_cycle_is_reported_with_its_path():
    graph = {"a": ["b"], "b": ["c"], "c": ["a"]}
    cycle = find_cycle(graph)
    assert cycle[0] == cycle[-1]
    assert set(cycle) == {"a", "b", "c"}
    with pytest.raises(CycleError) as err:
        topological_order(graph)
    assert "->" in str(err.value)


def test_self_dependency_is_a_cycle():
    assert find_cycle({"a": ["a"]}) == ["a", "a"]


def test_cycle_inside_a_larger_graph():
    graph = {"root": [], "x": ["root", "y"], "y": ["z"], "z": ["x"], "leaf": ["x"]}
    cycle = find_cycle(graph)
    assert set(cycle[:-1]) == {"x", "y", "z"}


def test_missing_dependency_is_rejected():
    with pytest.raises(MissingDependencyError):
        topological_order({"a": ["ghost"]})


def test_topological_order_puts_dependencies_first():
    graph = {"load": [], "clean": ["load"], "features": ["clean"], "stats": ["clean"], "report": ["features", "stats"]}
    order = topological_order(graph)
    pos = {n: i for i, n in enumerate(order)}
    for node, deps in graph.items():
        for d in deps:
            assert pos[d] < pos[node]


def test_deep_chain_does_not_hit_recursion_limit():
    graph = {f"n{i}": [f"n{i - 1}"] if i else [] for i in range(20_000)}
    assert find_cycle(graph) is None
    assert topological_order(graph)[0] == "n0"


def test_scheduler_rejects_cycle_before_starting_workers():
    s = Scheduler(workers=2)
    s.add(Job("a", echo, args=(1,), deps=("b",)))
    s.add(Job("b", echo, args=(2,), deps=("a",)))
    t = time.perf_counter()
    with pytest.raises(CycleError):
        s.run()
    assert time.perf_counter() - t < 0.5
