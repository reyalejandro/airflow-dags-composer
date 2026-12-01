#!/usr/bin/env bash
# Inicio rápido: instala Airflow con el constraints oficial, corre lint y pruebas,
# ejecuta los dos DAGs para una fecha (por defecto, ayer en UTC) y muestra el reporte.
# Uso: ./run.sh [YYYY-MM-DD]      Variables: AIRFLOW_VERSION (3.4.0), PYTHON (python3)
set -euo pipefail
cd "$(dirname "$0")"

AIRFLOW_VERSION="${AIRFLOW_VERSION:-3.4.0}"
PY="${PYTHON:-python3}"
PYV=$("$PY" -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")')
DAY="${1:-$("$PY" -c 'import datetime as d; print((d.datetime.now(d.timezone.utc) - d.timedelta(days=1)).date())')}"

if [ ! -f ".venv/.airflow-${AIRFLOW_VERSION}" ]; then
  echo "==> Instalando Airflow ${AIRFLOW_VERSION} para Python ${PYV} (constraints oficial)"
  # Al cambiar de versión se borra también la base de metadata: una 3.3.1 no conoce las
  # migraciones de una 3.4.0 y `airflow db migrate` fallaría. Los datos de data/ quedan.
  rm -rf .venv .airflow && "$PY" -m venv .venv
  .venv/bin/pip install -q --upgrade pip
  .venv/bin/pip install -q "apache-airflow==${AIRFLOW_VERSION}" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYV}.txt"
  .venv/bin/pip install -q -r requirements-dev.txt
  touch ".venv/.airflow-${AIRFLOW_VERSION}"
fi

export PATH="$PWD/.venv/bin:$PATH"
export AIRFLOW_HOME="$PWD/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export WEATHER_DATA_DIR="$PWD/data/weather"

echo "==> Lint y pruebas"
ruff check .
airflow db migrate > /dev/null
pytest -q

echo "==> Ejecutando los DAGs para ${DAY}"
airflow dags test weather_etl_daily "${DAY}"
# Si el ETL falló no hay marcador: cortar acá en vez de dejar al sensor esperando una hora.
test -f "$WEATHER_DATA_DIR/curated/date=${DAY}/_SUCCESS" || { echo "El ETL no terminó para ${DAY}" >&2; exit 1; }
airflow dags test weather_quality_daily "${DAY}"

REPORT="$WEATHER_DATA_DIR/reports/date=${DAY}/quality.json"
cp "$REPORT" site/latest-run.json
python - "$REPORT" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
print(f"\n==> Reporte de calidad {r['day']}: {'OK' if r['passed'] else 'FALLÓ'}")
for c in r["checks"]:
    print(f"  [{'x' if c['passed'] else ' '}] {c['name']}: {c['detail']}")
print("  resumen:", json.dumps(r["summary"], ensure_ascii=False))
sys.exit(0 if r["passed"] else 1)
PY
