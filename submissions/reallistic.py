"""Build graph simulator challenge — submission template.

Implement build_all() to build all targets in the graph as fast as possible.

Rules:
- You must call target.build() for each target — do not skip or replace it.
- Every target must be built exactly once.
- A target must not be built until all of its dependencies have completed.

targets:
  - item_0
    - item_2
    - item_3
  - item_1
    - item_2
    - item_3
  - item_2 (no children)
  - item_3 (no children)

defferred:
  - item_2: [item_0, item_1]
  - item_3: [item_0, item_1]
"""

import concurrent.futures
import os
import queue
import threading
from typing import OrderedDict

from graph import BuildGraph


def _worker(
    results: dict[str, bytes],
    scheduled: dict[str, tuple[concurrent.futures.Future, threading.Event]],
    graph: BuildGraph,
    build_queue: queue.Queue,
) -> None:
    while True:
        target_name = build_queue.get()
        dep_results = {}
        try:
            for dep in graph.targets[target_name].deps:
                if dep.name in results:
                    dep_results[dep.name] = results[dep.name]
                elif dep.name in scheduled and scheduled[dep.name][1].is_set():
                    dep_results[dep.name] = scheduled[dep.name][0].result()
                else:
                    raise ValueError(f"Dependency {dep.name} not found")

            scheduled[target_name][1].set()
            results[target_name] = graph.targets[target_name].build(dep_results)
            scheduled[target_name][0].set_result(results[target_name])
        except (concurrent.futures.TimeoutError, ValueError):
            build_queue.put(target_name)


def build_all(graph: BuildGraph) -> dict[str, bytes]:
    """Build all targets in the graph, respecting dependency order.

    Args:
        graph: The build graph to execute.

    Returns:
        A dict mapping target name to its build result (bytes).
    """
    cpu_count = os.cpu_count() or 5
    print(f"CPU count: {cpu_count}")
    results: dict[str, bytes] = {}
    scheduled: dict[str, tuple[concurrent.futures.Future, threading.Event]] = dict()
    build_queue = queue.SimpleQueue()
    threads = [
        threading.Thread(
            target=_worker, args=(results, scheduled, graph, build_queue), daemon=True
        )
        for _ in range(cpu_count)
    ]
    for thread in threads:
        thread.start()

    print(f"targets: {len(graph.targets)}")
    to_process = []

    for target in graph.targets.values():
        # No dependencies, build immediately
        if not target.deps:
            scheduled[target.name] = (concurrent.futures.Future(), threading.Event())
            build_queue.put(target.name)
        else:
            to_process.append(target.name)

    while to_process:
        next_to_process = OrderedDict()
        for target_name in to_process:
            can_schedule = True
            for dep in graph.targets[target_name].deps:
                if dep.name not in scheduled:
                    if dep.name not in next_to_process:
                        next_to_process[dep.name] = None
                    next_to_process[target_name] = None
                    can_schedule = False
                    break
            if can_schedule:
                scheduled[target_name] = (
                    concurrent.futures.Future(),
                    threading.Event(),
                )
                build_queue.put(target_name)

        to_process = list(next_to_process.keys())

    for fut, _ in scheduled.values():
        fut.result()

    return results
