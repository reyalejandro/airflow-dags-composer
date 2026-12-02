"""Pruebas unitarias de extracción, transformación, carga y controles (sin red ni scheduler)."""

import json
import re
from datetime import date, timedelta
from pathlib import Path

import pytest
import weather_lib as wl

FIXTURE = Path(__file__).parent / "fixtures" / "open_meteo_2026-11-30.json"
DAY = "2026-11-30"
CHECKED_ON = "2026-12-01"


@pytest.fixture
def payload():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


@pytest.fixture
def rows(payload):
    return wl.parse_hourly(payload, DAY)


def test_build_url_pins_the_logical_date():
    yesterday = str(date.today() - timedelta(days=1))
    url = wl.build_url(yesterday, -34.61, -58.38)
    assert url.startswith(wl.API_URL)
    assert f"start_date={yesterday}" in url and f"end_date={yesterday}" in url
    assert "timezone=UTC" in url


def test_build_url_uses_archive_for_old_dates():
    # el endpoint de pronóstico sólo cubre ~92 días hacia atrás y responde 400 para fechas viejas
    old = str(date.today() - timedelta(days=91))
    assert wl.build_url(old, -34.61, -58.38).startswith(wl.ARCHIVE_URL + "?")


def test_parse_hourly_gives_24_flat_rows(rows):
    assert len(rows) == 24
    assert rows[0] == {
        "day": DAY,
        "hour": 0,
        "temperature_c": 26.6,
        "humidity_pct": 53,
        "precipitation_mm": 0.0,
        "wind_kmh": 14.2,
    }
    assert [r["hour"] for r in rows] == list(range(24))


def test_parse_hourly_drops_other_days(payload):
    assert wl.parse_hourly(payload, "2026-12-01") == []


def test_parse_hourly_rejects_misaligned_arrays(payload):
    payload["hourly"]["precipitation"].pop()
    with pytest.raises(ValueError, match="precipitation"):
        wl.parse_hourly(payload, DAY)


def test_summarize(rows):
    s = wl.summarize(rows)
    assert s["rows"] == 24
    assert s["temperature_min_c"] == 23.1
    assert s["temperature_max_c"] == 32.9
    assert s["precipitation_total_mm"] == 0.0
    assert s["wind_max_kmh"] == 14.2


def test_csv_roundtrip(tmp_path, rows):
    path = tmp_path / "curated" / "hourly.csv"
    wl.write_csv(path, rows)
    assert wl.read_csv(path) == rows


def test_load_is_idempotent(tmp_path, rows):
    db = tmp_path / "weather.db"
    assert wl.load_sqlite(db, DAY, rows) == 24
    assert wl.load_sqlite(db, DAY, rows) == 24  # segunda corrida de la misma fecha
    assert len(wl.read_day(db, DAY)) == 24


def test_write_json_overwrites_partition(tmp_path):
    path = wl.partition(tmp_path, "raw", DAY) / "x.json"
    wl.write_json(path, {"v": 1})
    wl.write_json(path, {"v": 2})
    assert json.loads(path.read_text()) == {"v": 2}
    assert path.parent.name == f"date={DAY}"
    assert [p.name for p in path.parent.iterdir()] == ["x.json"]  # sin temporales sueltos


def test_checks_pass_on_real_data(rows):
    assert all(c["passed"] for c in wl.run_checks(rows, DAY, CHECKED_ON))


@pytest.mark.parametrize(
    "mutate, failing",
    [
        (lambda r: r.pop(), "row_count"),
        (lambda r: r[3].update(temperature_c=None), "no_nulls"),
        (lambda r: r[5].update(humidity_pct=140), "values_in_range"),
    ],
)
def test_each_check_catches_its_problem(rows, mutate, failing):
    mutate(rows)
    failed = {c["name"] for c in wl.run_checks(rows, DAY, CHECKED_ON) if not c["passed"]}
    assert failed == {failing}


@pytest.mark.parametrize("checked_on", [DAY, "2026-11-29"])
def test_forecast_day_fails(rows, checked_on):
    # pedir hoy o una fecha futura trae un pronóstico de la API, no datos del día
    failed = {c["name"] for c in wl.run_checks(rows, DAY, checked_on) if not c["passed"]}
    assert failed == {"day_is_past"}


def test_report_shape(rows):
    report = wl.build_report(DAY, rows, "2026-12-01T00:00:00Z")
    assert report["passed"] is True
    assert report["summary"]["rows"] == 24
    assert len(report["hourly"]) == 24


@pytest.mark.parametrize("checked_on", [CHECKED_ON, DAY])
def test_report_has_no_dates(rows, checked_on):
    # el reporte se publica tal cual en la página (site/latest-run.json): sin fechas ni horas
    report = wl.build_report(DAY, rows, checked_on + "T06:30:00Z")
    assert not re.search(r"\d{4}-\d\d-\d\d|\d\d:\d\d", json.dumps(report)), report
