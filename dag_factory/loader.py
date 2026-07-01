"""Turn validated YAML configs into Airflow DAG objects."""

from __future__ import annotations

import importlib
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable

import yaml
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from dag_factory.schema import ConfigError, validate_config

DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def load_config(path: str | Path) -> dict[str, Any]:
    """Read and validate one YAML pipeline config."""
    raw = Path(path).read_text(encoding="utf-8")
    config = yaml.safe_load(raw)
    validate_config(config)
    return config


def _resolve_callable(dotted_path: str) -> Callable:
    module_path, _, attr = dotted_path.rpartition(".")
    if not module_path:
        raise ConfigError(f"'{dotted_path}' is not a dotted path (module.function)")
    module = importlib.import_module(module_path)
    try:
        return getattr(module, attr)
    except AttributeError as exc:
        raise ConfigError(f"'{attr}' not found in module '{module_path}'") from exc


def _build_task(dag: DAG, task_id: str, spec: dict[str, Any]):
    common = {"task_id": task_id, "dag": dag}
    if "retries" in spec:
        common["retries"] = spec["retries"]

    operator = spec["operator"]
    if operator == "bash":
        return BashOperator(bash_command=spec["bash_command"], **common)
    if operator == "python":
        return PythonOperator(
            python_callable=_resolve_callable(spec["callable"]),
            op_kwargs=spec.get("op_kwargs", {}),
            **common,
        )
    return EmptyOperator(**common)


def build_dag(config: dict[str, Any]) -> DAG:
    """Build a DAG from an already-validated config mapping."""
    default_args = {**DEFAULT_ARGS, **config.get("default_args", {})}
    if "owner" in config:
        default_args["owner"] = config["owner"]

    dag = DAG(
        dag_id=config["dag_id"],
        description=config.get("description"),
        schedule=config["schedule"],
        start_date=datetime.fromisoformat(str(config["start_date"])),
        catchup=config.get("catchup", False),
        tags=config.get("tags", []),
        max_active_runs=config.get("max_active_runs", 1),
        default_args=default_args,
    )

    tasks = {
        task_id: _build_task(dag, task_id, spec)
        for task_id, spec in config["tasks"].items()
    }
    for task_id, spec in config["tasks"].items():
        for upstream_id in spec.get("depends_on", []):
            tasks[task_id].set_upstream(tasks[upstream_id])

    return dag


def load_dags_from_dir(configs_dir: str | Path) -> dict[str, DAG]:
    """Build every DAG defined by *.yml / *.yaml files under configs_dir.

    Returns a mapping dag_id -> DAG, ready to be injected into a module's
    globals() so the Airflow scheduler discovers them.
    """
    configs_dir = Path(configs_dir)
    dags: dict[str, DAG] = {}
    for path in sorted(configs_dir.glob("*.y*ml")):
        config = load_config(path)
        dag_id = config["dag_id"]
        if dag_id in dags:
            raise ConfigError(f"duplicate dag_id '{dag_id}' (file: {path.name})")
        dags[dag_id] = build_dag(config)
    return dags
