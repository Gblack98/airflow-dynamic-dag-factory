from pathlib import Path

import pytest

from dag_factory import build_dag, load_config, load_dags_from_dir
from dag_factory.schema import ConfigError

CONFIGS_DIR = Path(__file__).resolve().parent.parent / "configs"


def test_all_shipped_configs_build():
    dags = load_dags_from_dir(CONFIGS_DIR)
    assert set(dags) == {"daily_sales_etl", "hourly_events_ingest", "weekly_reporting"}


def test_daily_sales_etl_structure():
    dag = build_dag(load_config(CONFIGS_DIR / "daily_sales_etl.yml"))
    assert set(dag.task_ids) == {"extract", "transform", "load_warehouse", "notify"}
    assert dag.get_task("transform").upstream_task_ids == {"extract"}
    assert dag.get_task("notify").upstream_task_ids == {"load_warehouse"}
    # per-task override beats factory default
    assert dag.get_task("load_warehouse").retries == 3


def test_fan_out_fan_in_dependencies():
    dag = build_dag(load_config(CONFIGS_DIR / "weekly_reporting.yml"))
    export = dag.get_task("export_dashboards")
    assert export.upstream_task_ids == {"refresh_finance_marts", "refresh_growth_marts"}
    assert dag.get_task("start").downstream_task_ids == {
        "refresh_finance_marts",
        "refresh_growth_marts",
    }


def test_factory_defaults_applied():
    dag = build_dag(load_config(CONFIGS_DIR / "hourly_events_ingest.yml"))
    assert dag.catchup is False
    assert dag.max_active_runs == 3
    assert dag.get_task("land_events").retries == 2


def test_duplicate_dag_id_rejected(tmp_path):
    config = (CONFIGS_DIR / "daily_sales_etl.yml").read_text()
    (tmp_path / "a.yml").write_text(config)
    (tmp_path / "b.yml").write_text(config)
    with pytest.raises(ConfigError, match="duplicate dag_id"):
        load_dags_from_dir(tmp_path)


def test_bad_callable_path_rejected():
    config = load_config(CONFIGS_DIR / "daily_sales_etl.yml")
    config["tasks"]["extract"]["callable"] = "dag_factory.callables.does_not_exist"
    with pytest.raises(ConfigError, match="not found in module"):
        build_dag(config)
