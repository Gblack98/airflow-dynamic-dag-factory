from pathlib import Path

from airflow.models import DagBag

DAGS_DIR = Path(__file__).resolve().parent.parent / "dags"


def test_dagbag_imports_without_errors():
    dagbag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    assert dagbag.import_errors == {}
    assert len(dagbag.dags) == 3
