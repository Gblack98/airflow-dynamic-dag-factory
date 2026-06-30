import pytest

from dag_factory.schema import ConfigError, validate_config


def valid_config():
    return {
        "dag_id": "demo",
        "schedule": "@daily",
        "start_date": "2026-01-01",
        "tasks": {
            "a": {"operator": "empty"},
            "b": {"operator": "bash", "bash_command": "echo b", "depends_on": ["a"]},
        },
    }


def test_valid_config_passes():
    validate_config(valid_config())


def test_missing_required_key():
    config = valid_config()
    del config["schedule"]
    with pytest.raises(ConfigError, match="missing required keys.*schedule"):
        validate_config(config)


def test_unknown_dag_key_rejected():
    config = valid_config()
    config["schedulle"] = "@daily"
    with pytest.raises(ConfigError, match="unknown keys.*schedulle"):
        validate_config(config)


def test_unsupported_operator():
    config = valid_config()
    config["tasks"]["a"]["operator"] = "spark"
    with pytest.raises(ConfigError, match="unsupported operator 'spark'"):
        validate_config(config)


def test_bash_task_requires_command():
    config = valid_config()
    del config["tasks"]["b"]["bash_command"]
    with pytest.raises(ConfigError, match="requires 'bash_command'"):
        validate_config(config)


def test_dependency_on_unknown_task():
    config = valid_config()
    config["tasks"]["b"]["depends_on"] = ["ghost"]
    with pytest.raises(ConfigError, match="unknown task 'ghost'"):
        validate_config(config)


def test_cycle_detected():
    config = valid_config()
    config["tasks"]["a"]["depends_on"] = ["b"]
    with pytest.raises(ConfigError, match="cycle"):
        validate_config(config)


def test_empty_tasks_rejected():
    config = valid_config()
    config["tasks"] = {}
    with pytest.raises(ConfigError, match="non-empty"):
        validate_config(config)
