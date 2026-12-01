"""Pruebas de integridad: los DAGs cargan, no tienen ciclos y respetan las convenciones."""

from pathlib import Path

import pytest

try:  # Airflow 3.x moderno
    from airflow.dag_processing.dagbag import DagBag
except ImportError:  # versiones donde sigue en models
    from airflow.models.dagbag import DagBag

DAGS_FOLDER = Path(__file__).resolve().parents[1] / "dags"
EXPECTED = {"weather_etl_daily", "weather_quality_daily"}


@pytest.fixture(scope="session")
def dagbag():
    return DagBag(dag_folder=str(DAGS_FOLDER))  # ejemplos apagados con AIRFLOW__CORE__LOAD_EXAMPLES


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags_present(dagbag):
    assert set(dagbag.dag_ids) == EXPECTED


@pytest.mark.parametrize("dag_id", sorted(EXPECTED))
def test_tags_owner_and_retries(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    assert dag.tags, "cada DAG necesita tags para filtrarlo en la UI"
    assert "composer" in dag.tags
    for t in dag.tasks:
        assert t.owner not in ("", "airflow"), f"{t.task_id} sin owner real"
    assert dag.catchup is False


@pytest.mark.parametrize("dag_id", sorted(EXPECTED))
def test_no_cycles(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    state = {}

    def visit(task_id):
        assert state.get(task_id) != "visiting", f"ciclo en {task_id}"
        if state.get(task_id) == "done":
            return
        state[task_id] = "visiting"
        for child in dag.get_task(task_id).downstream_task_ids:
            visit(child)
        state[task_id] = "done"

    for t in dag.task_ids:
        visit(t)


def test_etl_order_retries_and_templates(dagbag):
    dag = dagbag.get_dag("weather_etl_daily")
    assert dag.get_task("extract").downstream_task_ids == {"transform"}
    assert dag.get_task("transform").downstream_task_ids == {"load"}
    extract = dag.get_task("extract")
    assert extract.retries == 3
    assert "{{ ds }}" in extract.op_args
    assert "{{ params.latitude }}" in extract.op_args


def test_quality_waits_for_load(dagbag):
    dag = dagbag.get_dag("weather_quality_daily")
    sensor = dag.get_task("wait_for_load")
    assert sensor.mode == "reschedule"
    assert sensor.downstream_task_ids == {"check_quality"}
    assert dag.get_task("check_quality").retries == 0
