"""Single Airflow entrypoint: every YAML file in configs/ becomes a DAG.

Adding a pipeline is a config change, not a new Python file.
"""

from pathlib import Path

from dag_factory import load_dags_from_dir

CONFIGS_DIR = Path(__file__).resolve().parent.parent / "configs"

globals().update(load_dags_from_dir(CONFIGS_DIR))
