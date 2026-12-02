# airflow-dags-composer

[![ci](https://github.com/reyalejandro/airflow-dags-composer/actions/workflows/ci.yml/badge.svg)](https://github.com/reyalejandro/airflow-dags-composer/actions/workflows/ci.yml)
[![pages](https://github.com/reyalejandro/airflow-dags-composer/actions/workflows/pages.yml/badge.svg)](https://reyalejandro.github.io/airflow-dags-composer/)

> **English summary.** Two Apache Airflow 3 DAGs (TaskFlow API) built for Google Cloud Composer:
> `weather_etl_daily`, an idempotent daily ETL keyed on the logical date `{{ ds }}` that pulls hourly
> weather from the free Open-Meteo API, transforms it with plain Python and loads it into SQLite plus
> date-partitioned files; and `weather_quality_daily`, a data quality DAG that waits for that load and
> runs four checks. pytest checks the DagBag (no import errors, no cycles, tags, owners) and the
> transform functions. GitHub Actions installs Airflow with the official constraints file and really
> runs both DAGs against Airflow 3.3.1 (the version Composer ships today) and 3.4.0 (latest on PyPI).
> One command after cloning: `./run.sh`. Live page with the latest published run (scheduled daily):
> **https://reyalejandro.github.io/airflow-dags-composer/**

## Qué resuelve

Un pipeline de datos diario tiene tres problemas típicos: que una re-ejecución duplique datos, que
un dato malo llegue a los reportes sin que nadie se entere, y que un DAG roto se descubra recién
cuando ya está en el entorno de producción. Este repo muestra cómo lo encaro en Airflow 3 pensando en
Cloud Composer:

- **Idempotencia por fecha lógica**: cada corrida es dueña de un día (`{{ ds }}`). Re-ejecutarla
  reemplaza ese día; nunca duplica.
- **Calidad de datos como código**: un DAG aparte valida la partición y falla si algo no cierra.
- **Pruebas antes de desplegar**: pytest carga el DagBag y prueba las funciones; el CI corre los
  DAGs de verdad contra la misma versión de Airflow que usa Composer.

## Diagrama

```mermaid
flowchart LR
    subgraph ETL["DAG weather_etl_daily (@daily, retries=3)"]
        E["extract<br/>Open-Meteo, día {{ ds }}"] --> T["transform<br/>Python puro"] --> L["load<br/>DELETE + INSERT en SQLite"]
    end
    API[(Open-Meteo API)] --> E
    E --> RAW["raw/date=ds/open_meteo.json"]
    T --> CUR["curated/date=ds/hourly.csv"]
    L --> DB[("weather.db<br/>hourly_weather")]
    L --> OK["curated/date=ds/_SUCCESS"]
    subgraph DQ["DAG weather_quality_daily (@daily)"]
        S["wait_for_load<br/>sensor reschedule"] --> C["check_quality<br/>4 controles, retries=0"]
    end
    OK -. lo espera .-> S
    DB --> C
    C --> REP["reports/date=ds/quality.json"]
```

## Paso a paso

1. **`extract`** primero borra el `_SUCCESS` que pudiera haber dejado una corrida anterior de esa
   fecha (si no, al re-ejecutarla el sensor aceptaría el marcador viejo antes de la carga nueva).
   Después arma la URL de Open-Meteo con `start_date = end_date = {{ ds }}` y la latitud y longitud
   de los `params` del DAG (por defecto, Buenos Aires): usa el endpoint de pronóstico, que cubre unos
   92 días hacia atrás, y el de archivo histórico para fechas de más de 90 días. La baja con `urllib`
   y guarda la respuesta cruda en `raw/date=<ds>/open_meteo.json`. Un error de red levanta excepción
   y Airflow reintenta 3 veces con espera exponencial.
2. **`transform`** aplana las listas horarias en 24 filas (`day`, `hour`, temperatura, humedad,
   precipitación, viento), verifica que todas las listas tengan el mismo largo y escribe
   `curated/date=<ds>/hourly.csv`.
3. **`load`** abre SQLite y, en **una sola transacción**, borra las filas de ese día e inserta las
   nuevas (`PRIMARY KEY (day, hour)`). Al final deja el marcador `_SUCCESS` en la partición.
4. **`wait_for_load`** (otro DAG, misma fecha lógica) es un sensor TaskFlow en modo `reschedule`: mira
   si existe `_SUCCESS` y, si no, libera el worker y vuelve a mirar en 60 s (máximo 1 hora).
5. **`check_quality`** lee el día desde SQLite y corre 4 controles: 24 filas, sin nulos, valores en
   rango físico y que el día ya haya terminado al momento del control (si se pide hoy o una fecha
   futura, la API devuelve un pronóstico y no datos del día). Duplicados o filas de otra fecha no se
   controlan porque no pueden llegar: la tabla tiene clave `(day, hour)` y se lee con `WHERE day = ds`.
   Escribe `reports/date=<ds>/quality.json` y, si algo falla, la tarea falla **sin reintentos** (un
   dato malo no se arregla reintentando).

Las tareas sólo se pasan por XCom rutas de archivo y un resumen chico, nunca los datos.

Para armar el proyecto desde cero (requisitos, orden de los archivos, comandos y salidas esperadas):
**[docs/paso-a-paso.md](docs/paso-a-paso.md)**.

## Inicio rápido

Requisitos: Linux, macOS o WSL con Python 3.11, 3.12 o 3.13 y salida a internet (Airflow no corre
nativo en Windows). En Debian, Ubuntu o WSL hace falta además el módulo venv:
`sudo apt install python3-venv` (sin él, `run.sh` falla con *ensurepip is not available*).

```bash
git clone https://github.com/reyalejandro/airflow-dags-composer && cd airflow-dags-composer
./run.sh                 # o cualquier fecha pasada: ./run.sh AAAA-MM-DD
```

`run.sh` crea `.venv`, instala `pip==26.3` y `apache-airflow==3.4.0` con el **constraints file
oficial** de esa versión y de tu Python, corre `ruff` y `pytest`, ejecuta los dos DAGs con `airflow dags test` para
ayer (UTC), y muestra el reporte de calidad. Para probar la versión de Composer:
`AIRFLOW_VERSION=3.3.1 ./run.sh` (al cambiar de versión de Airflow o de Python, `run.sh` recrea
`.venv` y la base de metadata de `.airflow/`; el CI prueba justo ese cambio de 3.4.0 a 3.3.1 en la misma carpeta). Los
datos quedan en `data/weather/` y la metadata de Airflow en `.airflow/` (ambos ignorados por git).
Si un control falla, `run.sh` igual muestra y copia el reporte con el detalle y termina con error.
Los DAGs tienen `start_date` en el inicio del archivo histórico de Open-Meteo: Airflow no corre ninguna
tarea para una fecha anterior a `start_date`, y con `catchup=False` no rellena fechas viejas por su cuenta.

Para ver la UI de Airflow con los DAGs: `source .venv/bin/activate && AIRFLOW_HOME=$PWD/.airflow
AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags airflow standalone` y abrir http://localhost:8080.

## Estructura

```
dags/
  weather_etl.py          DAG weather_etl_daily (extract → transform → load)
  weather_quality.py      DAG weather_quality_daily (sensor → controles)
  weather_lib/__init__.py funciones puras: URL, descarga, parseo, CSV, SQLite, controles, reporte
tests/
  test_dag_integrity.py   DagBag sin errores, sin ciclos, tags, owners, orden, plantillas
  test_weather_lib.py     transformación, idempotencia de la carga, cada control de calidad
  fixtures/               respuesta real de Open-Meteo de un día ya terminado
site/index.html           página publicada en GitHub Pages
docs/paso-a-paso.md       cómo se arma el proyecto de 0 a 100
run.sh                    inicio rápido (lo mismo que corre el CI)
```

## Local vs Cloud Composer

| | Local / CI | Cloud Composer |
|---|---|---|
| Scheduler | `airflow dags test` (una corrida en proceso) vía `./run.sh` | Scheduler administrado, `@daily` |
| Código | `dags/` del repo | `gs://<bucket-del-entorno>/dags/` (los mismos archivos) |
| Datos | `data/weather/` | `/home/airflow/gcs/data/weather`, que es la carpeta `data/` del bucket montada con gcsfuse |
| Versión | Airflow 3.4.0 y 3.3.1 en CI | `composer-3-airflow-3.3.1-build.10` (Python 3.11.8) es la más nueva que ofrece Composer hoy |
| Dependencias | constraints oficial | ninguna extra: las tareas usan la biblioteca estándar y `pendulum`, que ya viene con Airflow |

El código no cambia: `data_dir()` resuelve la carpeta `data/` hermana de `dags/`, que localmente es
la del repo y en Composer es la del bucket. Se puede forzar otra con la variable
`WEATHER_DATA_DIR`.

### Desplegar en Composer

```bash
DAGS=$(gcloud composer environments describe MI_ENTORNO --location us-central1 \
  --format="value(config.dagGcsPrefix)")          # gs://<bucket>/dags
gcloud storage rsync dags "$DAGS" --recursive --exclude=".*__pycache__.*"
```

Composer detecta los archivos nuevos en `dags/` y los parsea solo; `weather_lib` queda importable
porque la carpeta `dags/` está en el `sys.path` de Airflow. **Esto no está probado contra un entorno
real** (no tengo uno levantado: cuesta dinero por hora); lo que sí está probado es el mismo código
contra la misma versión de Airflow y Python que usa Composer.

## Conceptos de Airflow y Composer

Cada concepto, con dónde aparece en este repo.

- **DAG** (grafo dirigido acíclico): el pipeline completo, con su programación y sus reglas. Acá hay
  dos, declarados con `@dag(...)`: `weather_etl_daily` en `dags/weather_etl.py` y
  `weather_quality_daily` en `dags/weather_quality.py`. Los dos tienen `schedule="@daily"`,
  `catchup=False` (no rellena fechas viejas solo) y `max_active_runs=1`. Si hubiera un ciclo, el
  DagBag no lo cargaría y `test_no_import_errors` fallaría.
- **Tarea**: un paso del DAG; cada corrida crea una *task instance* con su estado y sus intentos.
  Son `extract`, `transform` y `load` en el ETL, y `wait_for_load` y `check_quality` en el de
  calidad. Las dependencias salen de pasar el resultado (`load(transform(raw, day), day)`) o de `>>`
  (`wait_for_load(day) >> check_quality(day)`).
- **Operador**: la plantilla de la que sale una tarea.
  - **PythonOperator**: corre una función Python. Acá no se escribe a mano: `@task` crea por debajo un
    `_PythonDecoratedOperator`, subclase de `PythonOperator` (así aparece en los logs del CI:
    `task=<Task(_PythonDecoratedOperator): extract>`), y por eso `test_dag_integrity.py` puede leer
    `extract.op_args` y llamar `extract.python_callable`.
  - **BashOperator**: corre un comando de shell. **No se usa en este repo**; el control de `run.sh`
    que corta si no hay marcador se podría escribir como
    `BashOperator(task_id="check_marker", bash_command='test -f "$WEATHER_DATA_DIR/curated/date={{ ds }}/_SUCCESS"')`.
  - **Operadores de Google** (paquete `apache-airflow-providers-google`, que trae Composer): tampoco
    se usan, porque las tareas sólo usan la biblioteca estándar y `pendulum`. Con BigQuery (ver «Qué
    mejoraría»), `load` pasaría a ser un `BigQueryInsertJobOperator` con un `MERGE` del día `{{ ds }}`, y
    `wait_for_load` un `GCSObjectExistenceSensor` sobre el `_SUCCESS` del bucket.
- **Sensor**: una tarea que espera una condición. `wait_for_load` es
  `@task.sensor(poke_interval=60, timeout=60 * 60, mode="reschedule")` y devuelve
  `PokeReturnValue(is_done=marker.exists())`. En modo `reschedule` libera el worker entre un
  chequeo y otro; en modo `poke` lo ocuparía la hora entera.
- **Fecha lógica `{{ ds }}`**: la fecha (`YYYY-MM-DD`) de la que es dueña la corrida. Es una
  plantilla Jinja que Airflow reemplaza justo antes de ejecutar: `day = "{{ ds }}"` se pasa como
  argumento, y con `airflow dags test weather_etl_daily AAAA-MM-DD` cada tarea recibe `AAAA-MM-DD`.
  Ese día define la URL de la API, las carpetas `date=<ds>` y las filas de SQLite. Ojo: en Airflow 3
  un `@daily` programado no tiene intervalo (los logs del CI muestran
  `data_interval_start = data_interval_end`), así que la corrida que se dispara a las 00:00 UTC
  tiene como `ds` ese mismo día, todavía sin terminar, y `day_is_past` fallaría. `run.sh` y la
  página lo evitan pasando la fecha de ayer explícita; para la programación de Composer habría que
  pedir el día anterior (`{{ macros.ds_add(ds, -1) }}`) o usar un timetable con intervalos.
- **Idempotencia**: correr la misma fecha dos veces deja el mismo resultado. `load_sqlite()` hace
  `DELETE` + `INSERT` del día en una transacción, `write_json()` y `write_csv()` reemplazan el
  archivo con `os.replace`, y `extract` borra primero el `_SUCCESS` viejo.
  `test_load_is_idempotent` carga dos veces y espera 24 filas.
- **Reintentos**: el ETL tiene en `default_args` `retries=3`, `retry_delay` de 1 minuto con
  `retry_exponential_backoff` y `execution_timeout` de 10 minutos, pensado para fallas de red de
  `fetch()`. En el de calidad el sensor hereda `retries=1` y `check_quality` tiene `retries=0`: un
  dato malo no se arregla reintentando.
- **Monitoreo**:
  - *UI de Airflow* (`airflow standalone` en local, o la del entorno en Composer): la vista Grid
    muestra el estado de cada tarea por fecha, cada intento tiene su log, la pestaña de plantillas
    muestra `{{ ds }}` ya reemplazado, y el `doc_md` de cada DAG se ve en su página.
  - *Logs*: en local quedan en `.airflow/logs/` (el CI los guarda como artefacto). En Composer los
    logs de las tareas también llegan a **Cloud Logging**, donde se puede buscar, por ejemplo, el
    texto `Controles fallidos para` que levanta `check_quality`.
  - *Cloud Monitoring*: Composer publica métricas del entorno y de las corridas (salud, DAGs y
    tareas fallidas) que se ven en su pestaña de monitoreo.
  - *Alertas*: **no hay ninguna configurada en este repo**. En Composer serían una política de
    alertas de Cloud Monitoring sobre tareas fallidas, una alerta basada en ese texto del log, o un
    `on_failure_callback` (ver «Qué mejoraría»). Hoy el aviso es la página: si los DAGs fallan, la
    página muestra la falla y el workflow de Pages queda en rojo.
- **Despliegue en Composer**: los DAGs se despliegan copiando `dags/` (con `weather_lib/`) a la
  carpeta `dags/` del bucket del entorno, como en «Desplegar en Composer». Composer los parsea solo,
  no hace falta instalar paquetes extra, y los datos caen en la carpeta `data/` del mismo bucket.

## Pruebas y CI

- `tests/test_dag_integrity.py`: el DagBag carga sin `import_errors`, están exactamente los dos DAGs,
  todos tienen tags (incluido `composer`) y `retries` en `default_args`, ninguna tarea tiene owner por
  defecto, `catchup=False`, `extract → transform → load`, `extract` tiene 3 reintentos, recibe
  `{{ ds }}` y `{{ params.latitude }}` y borra un `_SUCCESS` viejo, el sensor está en `reschedule` y
  el control tiene 0 reintentos. Un ciclo no necesita prueba propia: el DagBag no carga un DAG con ciclos.
- `tests/test_weather_lib.py`: 18 pruebas sobre una respuesta real guardada (endpoint según la
  fecha, 24 filas, valores, resumen, CSV ida y vuelta, **cargar dos veces el mismo día deja 24
  filas**, escritura atómica, que cada control detecte su problema y que el reporte no tenga fechas).
- `.github/workflows/ci.yml`: en cada push y PR (salvo los que sólo tocan `site/` o `.md`), matriz
  Airflow 3.3.1/Python 3.11 y 3.4.0/Python 3.12, corre `./run.sh` completo (lint, pruebas y ejecución
  real de los dos DAGs contra la API) y guarda los datos y logs como artefacto. El job de 3.3.1
  además corre `./run.sh <hoy>` y exige que falle sólo `day_is_past` con el reporte escrito. El de
  3.4.0 después corre `AIRFLOW_VERSION=3.3.1 ./run.sh` en la misma carpeta con una fecha fija de hace
  más de 90 días: prueba el cambio de versión que sugiere el Inicio rápido y el endpoint de archivo histórico.
- `.github/workflows/pages.yml`: programado a diario a las 06:30 UTC (GitHub puede demorar o saltear
  corridas programadas) y en cada cambio de `site/`: corre `./run.sh` y publica la página con el
  `quality.json` real de ayer, anotado con el evento y el enlace de la corrida que lo generó. Si los DAGs fallan, la página se publica igual
  mostrando la falla y la corrida queda en rojo. GitHub pausa los workflows programados tras 60 días
  sin actividad en el repo; cada corrida programada vuelve a habilitar el workflow por la API para
  reiniciar ese contador, y si el reporte igual tuviera más de dos días, la página lo advierte.

## Herramientas y metodologías

| Herramienta | Qué es | Qué hace en este proyecto | Para qué sirve |
|---|---|---|---|
| Apache Airflow 3 (3.4.0 / 3.3.1) | Orquestador de flujos de trabajo: los pipelines son DAGs en Python | Programa los dos DAGs `@daily`, reintenta, renderiza plantillas, corre el sensor | Correr procesos batch con dependencias, reintentos e historial |
| TaskFlow API (`airflow.sdk`) | Decoradores `@dag`, `@task`, `@task.sensor` | Convierte funciones Python en tareas; los `return` viajan por XCom | Menos código repetido que los operadores clásicos |
| Jinja (plantillas de Airflow) | Motor de plantillas que Airflow aplica antes de cada tarea | `{{ ds }}` y `{{ params.latitude }}` se reemplazan por la fecha y el lugar de la corrida | El mismo código sirve para cualquier fecha, incluidos backfills |
| Constraints file oficial de Airflow | Lista de versiones exactas probadas por Apache | `run.sh` instala Airflow con `constraints-<versión>/constraints-<python>.txt` | Instalación reproducible, sin choques de dependencias |
| Google Cloud Composer | Airflow administrado en Google Cloud | Entorno destino; desplegar es copiar `dags/` al bucket | No mantener scheduler, base de metadata ni workers |
| Cloud Storage + gcsfuse | Bucket del entorno montado como carpeta en `/home/airflow/gcs` | La carpeta `data/` recibe raw, curated y reports | Mismas rutas en local y en la nube |
| `gcloud` CLI | Línea de comandos de Google Cloud | Comandos documentados para obtener el bucket y sincronizar `dags/` | Desplegar sin consola web |
| Open-Meteo API | API pública de clima, gratis y sin clave | Fuente de los datos horarios: endpoint de pronóstico para los últimos 90 días y de archivo histórico para fechas anteriores | Fuente estable sin secretos que manejar |
| Python (urllib, csv, json, sqlite3) | Biblioteca estándar de Python | Extraer, transformar, cargar, controlar y reportar | Cero dependencias extra en Composer |
| pendulum | Biblioteca de fechas con zona horaria; dependencia del propio Airflow | `start_date` de los DAGs en UTC y el «hoy» UTC con el que se compara `day_is_past` (`pendulum.now("UTC")`) | Fechas UTC correctas sin instalar nada aparte |
| pip + venv | Instalador de paquetes y entornos virtuales de Python | `run.sh` crea `.venv` e instala Airflow, pytest y Ruff ahí | Instalación aislada que no toca el Python del sistema |
| SQLite | Base SQL embebida en un archivo | Tabla destino `hourly_weather` con clave `(day, hour)` | SQL real con transacciones sin instalar un servidor |
| pytest | Framework de pruebas de Python | Integridad del DagBag y pruebas unitarias | Detectar un DAG roto antes de que llegue a Composer |
| Ruff | Linter de Python muy rápido | Revisa `dags/` y `tests/` (reglas E, F, W, B) | Errores y malas prácticas en segundos |
| Bash (`run.sh`) | Script de shell | Un comando: instala, lint, pruebas y corre los DAGs | Mismos pasos en una laptop y en el CI |
| GitHub Actions | CI/CD de GitHub | Matriz de versiones en cada push; página diaria | Cada cambio queda probado de punta a punta |
| GitHub Pages | Hosting estático de GitHub | Publica `site/` con el último reporte real | Demo pública y gratis |
| Mermaid | Diagramas escritos como texto | El diagrama de este README | Documentación que vive con el código |

| Metodología / práctica | Cómo se aplica en este repo |
|---|---|
| Pipelines idempotentes | Cada corrida es dueña de un día: archivos reescritos de forma atómica (`os.replace`) y `DELETE + INSERT` del día en una transacción. Hay una prueba que carga dos veces y espera 24 filas. |
| Particionado por fecha (estilo Hive) | `raw/`, `curated/` y `reports/` usan carpetas `date=YYYY-MM-DD`. |
| Calidad de datos como código | Los controles son funciones Python con pruebas unitarias y frenan la corrida si fallan. |
| Reintentar lo transitorio, fallar rápido lo determinístico | Red: 3 reintentos con backoff exponencial y timeout. Controles de calidad: 0 reintentos. |
| Pruebas de integridad de DAGs | pytest carga el DagBag y revisa errores de importación, ciclos, tags y owners. |
| Shift-left / integración continua | Lint, pruebas y una corrida real en cada push, también con la versión de Airflow de Composer. |
| Paridad de entornos y configuración por entorno (12-factor) | El mismo código en local y en Composer; la carpeta de datos se cambia con `WEATHER_DATA_DIR`. |
| Higiene de la cadena de suministro | Constraints oficial, `pip` y herramientas de desarrollo con versión fija, acciones de GitHub fijadas por SHA, `persist-credentials: false` en el checkout y permisos mínimos en los workflows. Se fija la versión de cada paquete pero no su hash: el constraints oficial no trae hashes y mantenerlos a mano para todo Airflow no se sostiene (`ansible-nginx-endurecido`, con pocas dependencias, sí usa `--require-hashes`). |
| Documentación como código | `doc_md` en cada DAG (se ve en la UI de Airflow), README con Mermaid y página generada por el CI. |
| Trunk-based development | Commits chicos directo a `main`, cada uno validado por el CI. |

## Qué salió mal y cómo lo resolví

- **`run.sh` sin permiso de ejecución en el CI.** Lo creé en Windows y git lo guardó como `100644`;
  el primer CI falló con *Permission denied*. Lo arreglé con `git update-index --chmod=+x run.sh`.
- **`DagBag(include_examples=False)` ya no existe en Airflow 3.** Las pruebas fallaron con
  `TypeError` en las dos versiones. Saqué el argumento y apagué los ejemplos con
  `AIRFLOW__CORE__LOAD_EXAMPLES=False`, que es lo que `run.sh` ya exportaba. El import de `DagBag`
  prueba primero `airflow.dag_processing.dagbag` y si no `airflow.models.dagbag`.
- **El paso final copiaba el reporte a `site/`, que todavía no estaba en el repo.** Los DAGs habían
  corrido bien en las dos versiones (24 filas, controles OK) pero `cp` falló. Subí `site/`.
- **Un ETL fallido dejaba al sensor esperando una hora.** En `run.sh` agregué un corte: si después del
  ETL no existe `_SUCCESS`, termina con error en vez de lanzar el DAG de calidad.
- **El reporte salía en español y la página es en inglés.** Pasé los detalles de los controles a
  inglés; al alargar un docstring Ruff frenó el CI por una línea de más de 110 caracteres (E501) y
  la acorté. Es justo para lo que está el lint en `run.sh`.
- **Cambiar de versión con `AIRFLOW_VERSION` rompía `run.sh`.** Recreaba `.venv` pero conservaba la
  base de metadata de `.airflow/`; pasar de 3.4.0 a 3.3.1 deja una base con migraciones que 3.3.1 no
  conoce. Ahora borra también `.airflow/` al cambiar de versión, y el CI prueba ese cambio.
- **La página sólo publicaba corridas exitosas.** Si `run.sh` fallaba, el deploy no ocurría y la Home
  seguía mostrando el último reporte bueno como si fuera el último. Ahora el paso de los DAGs sigue
  aunque falle, la página muestra la falla con el enlace a la corrida y el workflow queda en rojo.
- **El diagrama no se leía en el celular.** El SVG de 900 de ancho quedaba con letra de ~4 px en una
  pantalla de 375 px. Agregué una versión vertical para pantallas angostas y el gráfico de
  temperatura se dibuja al ancho real de la tarjeta.
- **Una fecha vieja "corría" sin hacer nada.** Al probar `run.sh` en el CI con una fecha de hace
  más de 90 días, Airflow marcó la corrida como exitosa sin ejecutar ninguna tarea: la fecha era
  anterior al `start_date` que tenían entonces los DAGs. El corte de `run.sh` por falta de `_SUCCESS`
  lo detectó. Ahora `start_date` es el inicio del archivo histórico de Open-Meteo.
- **Composer no usa la última versión de Airflow.** PyPI tiene 3.4.0 pero Composer ofrece hasta
  3.3.1 con Python 3.11. Por eso el CI es una matriz con las dos combinaciones.
- **Decisión de diseño:** no usé scheduling por *assets* entre los dos DAGs porque en Airflow 3 una
  corrida disparada por un asset no tiene fecha lógica, y todo el diseño depende de `{{ ds }}`. Los
  dos DAGs son `@daily` y el segundo espera el marcador de la misma fecha.

## Qué mejoraría

- En Composer de verdad, cargar en **BigQuery** (proveedor de Google, `MERGE` por fecha) en vez de
  SQLite: SQLite sobre gcsfuse sirve para la demo pero no para escrituras concurrentes.
- Desplegar a Composer desde GitHub Actions con **Workload Identity Federation** (sin claves) y un
  entorno de staging antes de producción.
- Alertas por falla (`on_failure_callback` a Slack o correo) y un SLA o *deadline* por DAG.
- Controles de calidad con una herramienta dedicada (Great Expectations o Soda) si crecen.
