"""
### weather_quality_daily

Control de calidad de datos de la partición `{{ ds }}` que cargó `weather_etl_daily`:

1. **wait_for_load**: sensor en modo `reschedule` que espera el marcador `_SUCCESS` (no ocupa un
   worker mientras espera).
2. **check_quality**: lee el día desde SQLite, corre los controles (24 filas, sin nulos, rangos
   físicos y que el día ya haya terminado, o sea que no sea un pronóstico) y escribe
   `reports/date=<ds>/quality.json`. Si algún control falla, la tarea falla sin reintentos:
   un dato malo no se arregla reintentando.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
import weather_lib as wl
from airflow.sdk import PokeReturnValue, dag, task


@dag(
    dag_id="weather_quality_daily",
    schedule="@daily",
    # Una fecha lógica anterior a start_date no corre ninguna tarea (y la corrida sale "success"):
    # 1940 es el inicio del archivo de Open-Meteo. Con catchup=False no se rellena nada solo.
    start_date=pendulum.datetime(1940, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "alejandro.rey", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["data-quality", "composer"],
    doc_md=__doc__,
)
def weather_quality_daily():
    @task.sensor(poke_interval=60, timeout=60 * 60, mode="reschedule")
    def wait_for_load(day: str) -> PokeReturnValue:
        marker = wl.partition(wl.data_dir(), "curated", day) / "_SUCCESS"
        return PokeReturnValue(is_done=marker.exists())

    @task(retries=0)
    def check_quality(day: str) -> dict:
        rows = wl.read_day(wl.db_path(), day)
        report = wl.build_report(day, rows, pendulum.now("UTC").to_iso8601_string())
        wl.write_json(wl.partition(wl.data_dir(), "reports", day) / "quality.json", report)
        failed = [c["name"] for c in report["checks"] if not c["passed"]]
        if failed:
            raise ValueError(f"Controles fallidos para {day}: {failed}")
        return report["summary"]

    day = "{{ ds }}"
    wait_for_load(day) >> check_quality(day)


weather_quality_daily()
