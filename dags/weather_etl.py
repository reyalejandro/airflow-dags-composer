"""
### weather_etl_daily

ETL diario e idempotente por fecha lógica (`{{ ds }}`):

1. **extract**: borra el `_SUCCESS` de una corrida anterior de esa fecha (así el sensor no acepta
   un marcador viejo mientras esta corrida carga), baja de Open-Meteo las 24 horas del día `ds` y
   guarda la respuesta cruda en `raw/date=<ds>/open_meteo.json`.
2. **transform**: aplana la respuesta a filas horarias y escribe `curated/date=<ds>/hourly.csv`.
3. **load**: borra e inserta ese día en SQLite (`weather.db`) en una transacción y deja el
   marcador `curated/date=<ds>/_SUCCESS` que espera el DAG de calidad.

Re-ejecutar la misma fecha reemplaza la partición y las filas del día: no duplica nada.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
import weather_lib as wl
from airflow.sdk import Param, dag, task


@dag(
    dag_id="weather_etl_daily",
    schedule="@daily",
    # Una fecha lógica anterior a start_date no corre ninguna tarea (y la corrida sale "success"):
    # 1940 es el inicio del archivo de Open-Meteo. Con catchup=False no se rellena nada solo.
    start_date=pendulum.datetime(1940, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "alejandro.rey",
        "retries": 3,
        "retry_delay": timedelta(minutes=1),
        "retry_exponential_backoff": True,
        "execution_timeout": timedelta(minutes=10),
    },
    params={
        "latitude": Param(-34.61, type="number", description="Latitud (por defecto, Buenos Aires)"),
        "longitude": Param(-58.38, type="number", description="Longitud (por defecto, Buenos Aires)"),
    },
    tags=["etl", "open-meteo", "composer"],
    doc_md=__doc__,
)
def weather_etl_daily():
    @task
    def extract(day: str, latitude: str, longitude: str) -> str:
        (wl.partition(wl.data_dir(), "curated", day) / "_SUCCESS").unlink(missing_ok=True)
        payload = wl.fetch(wl.build_url(day, float(latitude), float(longitude)))
        path = wl.partition(wl.data_dir(), "raw", day) / "open_meteo.json"
        wl.write_json(path, payload)
        return str(path)

    @task
    def transform(raw_path: str, day: str) -> str:
        import json
        from pathlib import Path

        rows = wl.parse_hourly(json.loads(Path(raw_path).read_text(encoding="utf-8")), day)
        if not rows:
            raise ValueError(f"La API no devolvió horas para {day}")
        path = wl.partition(wl.data_dir(), "curated", day) / "hourly.csv"
        wl.write_csv(path, rows)
        return str(path)

    @task
    def load(curated_path: str, day: str) -> int:
        from pathlib import Path

        count = wl.load_sqlite(wl.db_path(), day, wl.read_csv(Path(curated_path)))
        (Path(curated_path).parent / "_SUCCESS").write_text(f"{count}\n", encoding="utf-8")
        return count

    day = "{{ ds }}"
    raw = extract(day, "{{ params.latitude }}", "{{ params.longitude }}")
    load(transform(raw, day), day)


weather_etl_daily()
