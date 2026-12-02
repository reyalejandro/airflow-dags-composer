# Paso a paso: armar este proyecto de 0 a 100

Guía para reconstruir `airflow-dags-composer` sin contexto previo. Cada paso dice qué archivo se crea,
por qué va en ese orden, qué comando se corre y qué salida esperar. Entre paréntesis figura el commit
del historial (`git log`) donde apareció cada cosa. El primer commit (`fc3545a`) trajo juntos el
código, las pruebas, `run.sh` y el CI; el orden de abajo es el orden lógico para escribirlos de nuevo.

## 0. Requisitos

| Qué | Para qué |
|---|---|
| Linux, macOS o WSL | Airflow no corre nativo en Windows |
| Python 3.11, 3.12 o 3.13 | Versiones con constraints oficial de Airflow 3.3.1 y 3.4.0 (Composer usa 3.11) |
| `python3-venv` (Debian, Ubuntu, WSL: `sudo apt install python3-venv`) | `run.sh` crea un entorno aislado `.venv`; sin el módulo falla con *ensurepip is not available* |
| git | Versionar y subir a GitHub |
| Salida a internet | `pip` baja Airflow y los DAGs llaman a la API de Open-Meteo (gratis, sin clave) |
| Cuenta de GitHub | CI con GitHub Actions y página con GitHub Pages |
| `gcloud` (opcional) | Sólo para desplegar en un entorno real de Cloud Composer |

No hace falta instalar Airflow a mano: lo instala `run.sh` (paso 8).

## 1. Repo vacío, `.gitignore` y `.gitattributes` (`fc3545a`)

```bash
mkdir airflow-dags-composer && cd airflow-dags-composer && git init -b main
```

- `.gitignore`: `.venv/`, `.airflow/` (metadata de Airflow), `data/` (datos generados),
  `site/latest-run.json` (lo genera el CI), cachés de Python, pytest y Ruff.
- `.gitattributes` con `* text=auto eol=lf`: el proyecto se editó en Windows y `run.sh` tiene que
  llegar a Linux con fin de línea LF o bash no lo ejecuta.

## 2. Configuración de herramientas: `pyproject.toml` y `requirements-dev.txt` (`fc3545a`)

- `pyproject.toml`: pytest con `pythonpath = ["dags"]` (así las pruebas importan `weather_lib` igual
  que Airflow, que pone `dags/` en el `sys.path`) y `testpaths = ["tests"]`; Ruff con
  `line-length = 110`, `target-version = "py311"` (la de Composer) y reglas `E, F, W, B`.
- `requirements-dev.txt`: `pytest==9.2.0` y `ruff==0.17.6`, con versión fija para que el CI sea
  reproducible. Airflow no va acá: se instala aparte con su constraints file.

## 3. Una respuesta real de la API como fixture (`fc3545a`)

`tests/fixtures/` guarda una respuesta real de Open-Meteo para Buenos Aires de un día ya terminado,
con las cuatro variables horarias que usa el ETL. El día es la constante `DAY` de
`tests/test_weather_lib.py` y el archivo es `FIXTURE`, `open_meteo_<DAY>.json`; las pruebas comparan
valores de ese día. Se guarda antes de escribir código para probar el parseo sin red. Para volver a
pedir ese mismo día se usa el endpoint de archivo histórico, que sirve cualquier fecha pasada (el de
pronóstico, `/v1/forecast`, responde 400 a partir de unos 92 días hacia atrás):

```bash
DAY=AAAA-MM-DD   # el valor de la constante DAY de tests/test_weather_lib.py
mkdir -p tests/fixtures
curl -s "https://archive-api.open-meteo.com/v1/archive?latitude=-34.61&longitude=-58.38&hourly=temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m&start_date=$DAY&end_date=$DAY&timezone=UTC" \
  -o "tests/fixtures/open_meteo_$DAY.json"
```

Salida esperada: un JSON con `hourly.time` de 24 horas y una lista de 24 valores por variable.
Para usar otro día hay que cambiar `DAY`, `FIXTURE`, `CHECKED_ON` (el día siguiente), el día anterior
que usa `test_forecast_day_fails` y los valores que comparan `test_parse_hourly_gives_24_flat_rows` y
`test_summarize`.

## 4. La lógica en funciones puras: `dags/weather_lib/__init__.py` (`fc3545a`)

Va antes que los DAGs porque se puede probar sin Airflow. Sólo usa la biblioteca estándar, así que en
Composer no hay que instalar nada. Funciones, en el orden en que las usa el pipeline:

1. `data_dir()` / `db_path()` / `partition()`: dónde escribir (`data/weather` al lado de `dags/`, o
   `WEATHER_DATA_DIR`) y carpetas `date=YYYY-MM-DD`.
2. `build_url(day, lat, lon)`: URL con `start_date = end_date = day`; endpoint de pronóstico o de
   archivo histórico si la fecha tiene más de 90 días.
3. `fetch(url)`: `urllib` con timeout; un error sube como excepción para que Airflow reintente.
4. `write_json()` y `write_csv()`: escritura atómica (temporal + `os.replace`).
5. `parse_hourly()`: aplana la respuesta en 24 filas y falla si las listas no tienen el mismo largo.
6. `load_sqlite()`: `CREATE TABLE IF NOT EXISTS` con `PRIMARY KEY (day, hour)` y `DELETE` + `INSERT`
   del día en una transacción. `read_day()` lo lee de vuelta.
7. `summarize()`, `run_checks()` y `build_report()`: resumen, los 4 controles y el reporte JSON.

## 5. Pruebas de la lógica: `tests/test_weather_lib.py` (`fc3545a`)

18 pruebas sobre el fixture (contando cada caso de `parametrize`): URL según la fecha, 24 filas,
descarte de otros días, listas desalineadas, resumen, CSV ida y vuelta, **cargar dos veces el mismo
día deja 24 filas**, escritura atómica sin temporales sueltos, que cada control detecte su problema y
que el reporte no tenga fechas. No necesitan red ni scheduler.

## 6. Los DAGs: `dags/weather_etl.py` y `dags/weather_quality.py` (`fc3545a`)

Con la lógica probada, los DAGs sólo la orquestan con la TaskFlow API (`from airflow.sdk import dag,
task`):

- `weather_etl_daily`: `extract → transform → load`, `@daily`, `catchup=False`,
  `max_active_runs=1`, 3 reintentos con backoff exponencial y timeout de 10 minutos. Recibe
  `{{ ds }}` y `{{ params.latitude }}` / `{{ params.longitude }}` como plantillas. Por XCom sólo
  viajan rutas de archivo.
- `weather_quality_daily`: un sensor `@task.sensor(mode="reschedule")` que espera
  `curated/date=<ds>/_SUCCESS` y `check_quality` con `retries=0`.

Cada DAG lleva `owner`, `tags` (incluido `composer`) y su docstring como `doc_md`, que se ve en la UI.

## 7. Pruebas de integridad: `tests/test_dag_integrity.py` (`fc3545a`, corregido en `fe01361`)

Carga el `DagBag` de `dags/` y verifica: sin errores de importación, exactamente los dos DAGs, tags,
owners, reintentos, `catchup=False`, el orden `extract → transform → load`, las plantillas, que
`extract` borre un `_SUCCESS` viejo y que el sensor esté en `reschedule`. Son 7 pruebas; con las 18
del paso 5 dan 25.

## 8. Un solo comando: `run.sh` (`fc3545a`, permiso de ejecución en `f4ff94d`)

Hace lo mismo en una laptop y en el CI:

1. Crea `.venv`, instala `pip==26.3` y `apache-airflow==<versión>` con el constraints oficial
   `constraints-<versión>/constraints-<python>.txt`, y `requirements-dev.txt`. Deja un marcador
   `.venv/.airflow-<versión>-py<python>`; si cambia la versión borra `.venv` y `.airflow/`.
2. Exporta `AIRFLOW_HOME=.airflow`, `AIRFLOW__CORE__DAGS_FOLDER=dags`,
   `AIRFLOW__CORE__LOAD_EXAMPLES=False` y `WEATHER_DATA_DIR=data/weather`.
3. `ruff check .`, `airflow db migrate` y `pytest -q`.
4. `airflow dags test weather_etl_daily <día>`, corte si no quedó `_SUCCESS`,
   `airflow dags test weather_quality_daily <día>`, copia el reporte a `site/latest-run.json` y lo
   imprime.

```bash
chmod +x run.sh && git update-index --chmod=+x run.sh   # sin esto, Linux lo rechaza
./run.sh                 # ayer en UTC; o una fecha: ./run.sh AAAA-MM-DD
AIRFLOW_VERSION=3.3.1 ./run.sh   # la versión que ofrece Composer
```

Salida esperada (tomada de un log real del CI; la primera vez la instalación tarda unos minutos):

```text
==> Instalando Airflow 3.3.1 para Python 3.11 (constraints oficial)
==> Lint y pruebas
All checks passed!
25 passed, 2 warnings in 1.28s
==> Ejecutando los DAGs para AAAA-MM-DD
... (logs de Airflow: extract, transform, load y check_quality en success)

==> Reporte de calidad AAAA-MM-DD: OK
  [x] row_count: 24 rows, expected 24
  [x] no_nulls: no nulls
  [x] values_in_range: all values in range
  [x] day_is_past: the day is over
  resumen: {"rows": 24, "temperature_min_c": 21.3, ...}
```

Con la fecha de hoy el reporte sale `FALLÓ` sólo por `day_is_past` (la API devuelve un pronóstico) y
`run.sh` termina con error: es el comportamiento buscado.

Para ver la UI: `source .venv/bin/activate && AIRFLOW_HOME=$PWD/.airflow
AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags airflow standalone` y abrir http://localhost:8080.

## 9. CI: `.github/workflows/ci.yml` (`fc3545a`, ampliado en `d18c3f2` y `79065cf`)

En cada push a `main` y en cada PR (salvo cambios sólo en `site/` o `.md`), una matriz corre
`./run.sh`:

- Airflow 3.3.1 con Python 3.11 (lo de Composer) y Airflow 3.4.0 con Python 3.12 (última en PyPI).
- El job de 3.3.1 corre además `./run.sh <hoy>` y exige que falle sólo `day_is_past`.
- El de 3.4.0 cambia a 3.3.1 en la misma carpeta con una fecha fija de hace más de 90 días
  (cambio de versión y endpoint de archivo histórico).
- Sube `data/weather/` y `.airflow/logs/` como artefacto. Acciones fijadas por SHA y
  `permissions: contents: read`.

```bash
gh repo create reyalejandro/airflow-dags-composer --public --source . --push   # una forma de subirlo
gh run watch <id> --exit-status
```

## 10. README y página: `README.md` y `site/index.html` (`02b3067`)

`site/index.html` es una página estática en inglés que lee `latest-run.json` con `fetch` y arma todo
con `textContent` (nada del JSON se interpreta como HTML): controles, resumen, gráfico de temperatura
y diagrama, con versión vertical para celular. En el mismo commit `run.sh` sumó el corte por falta de
`_SUCCESS`.

## 11. Publicación diaria: `.github/workflows/pages.yml` (`2ddddb6`, ampliado después)

- En GitHub, *Settings → Pages → Source: GitHub Actions* (el repo tiene `build_type: workflow`).
- Está programado a diario a las 06:30 UTC (GitHub puede demorar o saltear corridas programadas) y
  corre en cada cambio de `site/`: ejecuta `./run.sh`, anota en el
  JSON el resultado y el enlace de la corrida, y publica `site/` con `upload-pages-artifact` y
  `deploy-pages`. Si los DAGs fallan, la página muestra la falla y la corrida queda en rojo.
- Un job `keepalive` vuelve a habilitar el workflow por la API para que GitHub no lo pause a los 60
  días sin actividad.

Comprobación: `curl -sI https://reyalejandro.github.io/airflow-dags-composer/` responde `200`.

## 12. Desplegar en Cloud Composer (documentado, no probado contra un entorno real)

```bash
DAGS=$(gcloud composer environments describe MI_ENTORNO --location us-central1 \
  --format="value(config.dagGcsPrefix)")
gcloud storage rsync dags "$DAGS" --recursive --exclude=".*__pycache__.*"
```

Composer parsea los archivos nuevos de `dags/` y los datos van a la carpeta `data/` del bucket
(`/home/airflow/gcs/data`). No hay un entorno levantado porque cuesta dinero por hora.

## Errores que aparecieron en el camino

Están en una sola fuente: [«Qué salió mal y cómo lo resolví» del README](../README.md#qué-salió-mal-y-cómo-lo-resolví).
