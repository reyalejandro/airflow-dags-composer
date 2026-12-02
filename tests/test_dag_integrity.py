"""Pruebas de integridad: los DAGs cargan (el DagBag rechaza ciclos) y respetan las convenciones."""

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
    assert dag.default_args.get("retries", 0) >= 1, "lo transitorio (red, scheduler) se reintenta"
    for t in dag.tasks:
        assert t.owner not in ("", "airflow"), f"{t.task_id} sin owner real"
    assert dag.catchup is False


def test_etl_order_retries_and_templates(dagbag):
    dag = dagbag.get_dag("weather_etl_daily")
    assert dag.get_task("extract").downstream_task_ids == {"transform"}
    assert dag.get_task("transform").downstream_task_ids == {"load"}
    extract = dag.get_task("extract")
    assert extract.retries == 3
    assert "{{ ds }}" in extract.op_args
    assert "{{ params.latitude }}" in extract.op_args


def test_extract_clears_old_success_marker(dagbag, tmp_path, monkeypatch):
    # Sin esto, al re-ejecutar una fecha el sensor acepta el _SUCCESS de la corrida anterior.
    import weather_lib as wl

    monkeypatch.setenv("WEATHER_DATA_DIR", str(tmp_path))
    marker = wl.partition(tmp_path, "curated", "2026-11-30") / "_SUCCESS"
    marker.parent.mkdir(parents=True)
    marker.write_text("24")

    def offline(url):
        raise OSError("sin red")

    monkeypatch.setattr(wl, "fetch", offline)
    extract = dagbag.get_dag("weather_etl_daily").get_task("extract")
    with pytest.raises(OSError):
        extract.python_callable("2026-11-30", "-34.61", "-58.38")
    assert not marker.exists()


def test_quality_waits_for_load(dagbag):
    dag = dagbag.get_dag("weather_quality_daily")
    sensor = dag.get_task("wait_for_load")
    assert sensor.mode == "reschedule"
    assert sensor.downstream_task_ids == {"check_quality"}
    assert dag.get_task("check_quality").retries == 0
