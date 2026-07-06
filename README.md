# airflow-dynamic-dag-factory

YAML-driven DAG factory for Apache Airflow: one Python entrypoint, every pipeline is a config file. Configs are validated (schema, unknown keys, missing operator params, dependency cycles) before any DAG is built.

```
configs/*.yml  ──▶  dag_factory (validate + build)  ──▶  Airflow scheduler
```

## Add a pipeline

Drop a YAML file in `configs/`:

```yaml
dag_id: my_pipeline
schedule: "@daily"
start_date: "2026-01-01"
tasks:
  extract:
    operator: python
    callable: dag_factory.callables.extract
  load:
    operator: bash
    bash_command: "dbt run"
    depends_on: [extract]
```

Supported operators: `bash`, `python` (dotted-path callable), `empty`.

## Run tests

```bash
pip install -r requirements.txt
pytest
```
