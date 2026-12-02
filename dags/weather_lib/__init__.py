"""Funciones puras del ETL del clima: extraer, transformar, cargar y validar.

Sólo usa la biblioteca estándar de Python, así que corre igual en una laptop,
en GitHub Actions y en los workers de Cloud Composer sin instalar nada extra.
Los DAGs de esta carpeta las orquestan; las pruebas las ejercitan sin scheduler.
"""

from __future__ import annotations

import csv
import json
import os
import sqlite3
import urllib.parse
import urllib.request
from datetime import date, timedelta
from pathlib import Path

API_URL = "https://api.open-meteo.com/v1/forecast"  # cubre unos 92 días hacia atrás
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"  # desde 1940, para fechas más viejas
HOURLY_VARS = ("temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m")
COLUMNS = ("day", "hour", "temperature_c", "humidity_pct", "precipitation_mm", "wind_kmh")


def data_dir() -> Path:
    """Destino de los datos.

    Por defecto es la carpeta ``data/weather`` al lado de ``dags/``. En Cloud Composer
    ``dags/`` es ``/home/<usuario>/gcs/dags`` y su hermana ``data/`` es la carpeta
    ``data/`` del bucket del entorno, así que el mismo código escribe en el bucket.
    """
    env = os.environ.get("WEATHER_DATA_DIR")
    return Path(env) if env else Path(__file__).resolve().parents[2] / "data" / "weather"


def db_path() -> Path:
    return data_dir() / "weather.db"


def partition(base: Path, layer: str, day: str) -> Path:
    """Carpeta particionada por fecha al estilo Hive: ``<base>/<layer>/date=YYYY-MM-DD``."""
    return base / layer / f"date={day}"


def build_url(day: str, latitude: float, longitude: float) -> str:
    query = {
        "latitude": latitude,
        "longitude": longitude,
        "hourly": ",".join(HOURLY_VARS),
        "start_date": day,
        "end_date": day,
        "timezone": "UTC",
    }
    old = date.fromisoformat(day) < date.today() - timedelta(days=90)
    return f"{ARCHIVE_URL if old else API_URL}?{urllib.parse.urlencode(query)}"


def fetch(url: str, timeout: int = 30) -> dict:
    """GET con timeout. Un error de red o HTTP sube como excepción y el scheduler reintenta."""
    req = urllib.request.Request(url, headers={"User-Agent": "airflow-dags-composer/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 - URL fija https
        return json.load(resp)


def write_json(path: Path, obj) -> None:
    """Escritura atómica: archivo temporal y ``os.replace``. Reescribir la partición es idempotente."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def parse_hourly(payload: dict, day: str) -> list[dict]:
    """Convierte la respuesta horaria de Open-Meteo en filas planas del día pedido."""
    hourly = payload["hourly"]
    times = hourly["time"]
    for var in HOURLY_VARS:
        if len(hourly[var]) != len(times):
            raise ValueError(f"{var}: {len(hourly[var])} valores para {len(times)} horas")
    rows = []
    for i, ts in enumerate(times):
        if not ts.startswith(day):
            continue
        rows.append(
            {
                "day": day,
                "hour": int(ts[11:13]),
                "temperature_c": hourly["temperature_2m"][i],
                "humidity_pct": hourly["relative_humidity_2m"][i],
                "precipitation_mm": hourly["precipitation"][i],
                "wind_kmh": hourly["wind_speed_10m"][i],
            }
        )
    return rows


def write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp, path)


def read_csv(path: Path) -> list[dict]:
    def num(v: str):
        return None if v == "" else float(v)

    with path.open(newline="", encoding="utf-8") as fh:
        return [
            {"day": r["day"], "hour": int(r["hour"]), **{c: num(r[c]) for c in COLUMNS[2:]}}
            for r in csv.DictReader(fh)
        ]


def load_sqlite(db: Path, day: str, rows: list[dict]) -> int:
    """Carga idempotente: borra el día e inserta en una sola transacción."""
    db.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(db)
    try:
        with con:
            con.execute(
                "CREATE TABLE IF NOT EXISTS hourly_weather ("
                "day TEXT NOT NULL, hour INTEGER NOT NULL, temperature_c REAL, humidity_pct REAL, "
                "precipitation_mm REAL, wind_kmh REAL, PRIMARY KEY (day, hour))"
            )
            con.execute("DELETE FROM hourly_weather WHERE day = ?", (day,))
            con.executemany(
                "INSERT INTO hourly_weather VALUES (:day, :hour, :temperature_c, :humidity_pct, "
                ":precipitation_mm, :wind_kmh)",
                rows,
            )
        return con.execute("SELECT COUNT(*) FROM hourly_weather WHERE day = ?", (day,)).fetchone()[0]
    finally:
        con.close()


def read_day(db: Path, day: str) -> list[dict]:
    con = sqlite3.connect(db)
    con.row_factory = sqlite3.Row
    try:
        cur = con.execute("SELECT * FROM hourly_weather WHERE day = ? ORDER BY hour", (day,))
        return [dict(r) for r in cur]
    finally:
        con.close()


def summarize(rows: list[dict]) -> dict:
    temps = [r["temperature_c"] for r in rows if r["temperature_c"] is not None]
    rain = [r["precipitation_mm"] for r in rows if r["precipitation_mm"] is not None]
    wind = [r["wind_kmh"] for r in rows if r["wind_kmh"] is not None]
    return {
        "rows": len(rows),
        "temperature_min_c": min(temps, default=None),
        "temperature_max_c": max(temps, default=None),
        "temperature_avg_c": round(sum(temps) / len(temps), 1) if temps else None,
        "precipitation_total_mm": round(sum(rain), 2),
        "wind_max_kmh": max(wind, default=None),
    }


RANGES = {
    "temperature_c": (-60, 60),
    "humidity_pct": (0, 100),
    "precipitation_mm": (0, 500),
    "wind_kmh": (0, 400),
}


def run_checks(rows: list[dict], day: str, today: str, expected_rows: int = 24) -> list[dict]:
    """Controles de calidad: nombre, si pasó y detalle (en inglés, lo muestra la página).

    ``rows`` sale de SQLite con clave (day, hour) y ``WHERE day = ds``: duplicados y filas de otra
    fecha no pueden llegar, así que no se controlan. ``today`` es la fecha UTC del control.
    """
    nulls = [f"{c}@{r['hour']}" for r in rows for c in COLUMNS if r.get(c) is None]
    out_of_range = [
        f"{c}={r[c]}@{r['hour']}"
        for r in rows
        for c, (lo, hi) in RANGES.items()
        if r.get(c) is not None and not lo <= r[c] <= hi
    ]
    past = day < today  # el día terminó: si no, la API devolvió un pronóstico
    checks = [
        ("row_count", len(rows) == expected_rows, f"{len(rows)} rows, expected {expected_rows}"),
        ("no_nulls", not nulls, ", ".join(nulls[:5]) or "no nulls"),
        ("values_in_range", not out_of_range, ", ".join(out_of_range[:5]) or "all values in range"),
        ("day_is_past", past, "the day is over" if past else "the day is not over yet: forecast"),
    ]
    return [{"name": n, "passed": bool(ok), "detail": d} for n, ok, d in checks]


def build_report(day: str, rows: list[dict], now: str) -> dict:
    """Reporte sin fechas ni horas: la página lo publica tal cual (la fecha ya está en la ruta)."""
    checks = run_checks(rows, day, now[:10])
    return {
        "passed": all(c["passed"] for c in checks),
        "checks": checks,
        "summary": summarize(rows),
        "hourly": [{"hour": r["hour"], "temperature_c": r["temperature_c"]} for r in rows],
    }
