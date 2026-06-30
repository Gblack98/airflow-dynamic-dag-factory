"""Validation of pipeline configs before any DAG object is built.

Fail fast at parse time: a bad config must never produce a broken DAG
that only explodes at schedule time.
"""

from __future__ import annotations

from typing import Any

SUPPORTED_OPERATORS = {"bash", "python", "empty"}

REQUIRED_DAG_KEYS = {"dag_id", "schedule", "start_date", "tasks"}
OPTIONAL_DAG_KEYS = {
    "description",
    "catchup",
    "tags",
    "max_active_runs",
    "default_args",
    "owner",
}

REQUIRED_TASK_KEYS = {"operator"}
OPTIONAL_TASK_KEYS = {"depends_on", "bash_command", "callable", "op_kwargs", "retries"}


class ConfigError(ValueError):
    """Raised when a pipeline config is structurally invalid."""


def _fail(dag_id: str, message: str) -> None:
    raise ConfigError(f"[{dag_id}] {message}")


def validate_config(config: dict[str, Any]) -> None:
    """Validate a parsed YAML config. Raises ConfigError with a precise message."""
    if not isinstance(config, dict):
        raise ConfigError("Config root must be a mapping")

    dag_id = config.get("dag_id", "<missing dag_id>")

    missing = REQUIRED_DAG_KEYS - config.keys()
    if missing:
        _fail(dag_id, f"missing required keys: {sorted(missing)}")

    unknown = config.keys() - REQUIRED_DAG_KEYS - OPTIONAL_DAG_KEYS
    if unknown:
        _fail(dag_id, f"unknown keys: {sorted(unknown)}")

    tasks = config["tasks"]
    if not isinstance(tasks, dict) or not tasks:
        _fail(dag_id, "'tasks' must be a non-empty mapping of task_id -> task spec")

    for task_id, spec in tasks.items():
        _validate_task(dag_id, task_id, spec, known_ids=set(tasks))

    _detect_cycles(dag_id, tasks)


def _validate_task(dag_id: str, task_id: str, spec: Any, known_ids: set[str]) -> None:
    if not isinstance(spec, dict):
        _fail(dag_id, f"task '{task_id}' must be a mapping")

    missing = REQUIRED_TASK_KEYS - spec.keys()
    if missing:
        _fail(dag_id, f"task '{task_id}' missing keys: {sorted(missing)}")

    unknown = spec.keys() - REQUIRED_TASK_KEYS - OPTIONAL_TASK_KEYS
    if unknown:
        _fail(dag_id, f"task '{task_id}' has unknown keys: {sorted(unknown)}")

    operator = spec["operator"]
    if operator not in SUPPORTED_OPERATORS:
        _fail(
            dag_id,
            f"task '{task_id}' uses unsupported operator '{operator}' "
            f"(supported: {sorted(SUPPORTED_OPERATORS)})",
        )

    if operator == "bash" and "bash_command" not in spec:
        _fail(dag_id, f"bash task '{task_id}' requires 'bash_command'")
    if operator == "python" and "callable" not in spec:
        _fail(dag_id, f"python task '{task_id}' requires 'callable' (dotted path)")

    for dep in spec.get("depends_on", []):
        if dep not in known_ids:
            _fail(dag_id, f"task '{task_id}' depends on unknown task '{dep}'")


def _detect_cycles(dag_id: str, tasks: dict[str, Any]) -> None:
    """Depth-first cycle detection on the depends_on graph."""
    WHITE, GRAY, BLACK = 0, 1, 2
    color = {task_id: WHITE for task_id in tasks}

    def visit(node: str, path: list[str]) -> None:
        color[node] = GRAY
        for dep in tasks[node].get("depends_on", []):
            if color[dep] == GRAY:
                cycle = " -> ".join([*path, node, dep])
                _fail(dag_id, f"dependency cycle detected: {cycle}")
            if color[dep] == WHITE:
                visit(dep, [*path, node])
        color[node] = BLACK

    for task_id in tasks:
        if color[task_id] == WHITE:
            visit(task_id, [])
