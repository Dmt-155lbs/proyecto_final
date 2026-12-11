# Rebalanceo predictivo de Ecobici CDMX — proyecto final (PSets #1 a #4)

Un despachador de Ecobici tiene 10 camiones y 682 estaciones. Este proyecto le entrega, cada 15 minutos, la lista de estaciones que se quedarían sin bicis en la próxima hora, ordenadas por urgencia y con cuántas bicis reponer en cada una.

El proyecto completo va desde la fuente (CSV de viajes y feed GBFS) hasta el reentrenamiento en producción:

```
fuente → Raw → Bronze → Silver → Gold → OBT → features → modelo → API → predicciones por lote → monitoreo → reentrenamiento
 (Kestra)            (dbt en Snowflake)    (Spark)   (src/, MLflow)  (FastAPI)  (Kestra)          (Kestra)     (Kestra + aprobación humana)
```

| | |
|---|---|
| Modelo en producción | LightGBM de cuantil 0.75 que predice las salidas de los próximos 60 min por estación (`ecobici-modelo`, alias `champion`) |
| Métrica de negocio | Costo asimétrico 3:1: quedarse corto cuesta 3, pasarse cuesta 1 |
| Patrón | Batch cada 15 min por la API (`POST /predecir_lote`); ver `docs/despliegue.md` |
| Simulación | Noviembre 2026 en 10 lotes de 3 días, con deriva inducida desde L07 y 2 reentrenamientos aprobados (v1 → v3 → v4) |

Documentos: `docs/PSet4_memo_*.pdf`, `docs/PSet4_presentacion_*.pdf`, `docs/cambios.md` (qué cambió respecto de los PSets anteriores) y `docs/historial/` (entregables de los PSets #1 a #3).

---

## Contenido

1. [Estructura del repositorio](#1-estructura-del-repositorio)
2. [Requisitos](#2-requisitos)
3. [Variables de entorno y Snowflake](#3-variables-de-entorno-y-snowflake)
4. [Levantar la infraestructura](#4-levantar-la-infraestructura)
5. [Orden de ejecución completo (desde cero)](#5-orden-de-ejecución-completo-desde-cero)
6. [La API](#6-la-api-cómo-correr-el-servicio)
7. [Pruebas, CI y CD](#7-pruebas-ci-y-cd)
8. [Problemas conocidos](#8-problemas-conocidos)

---

## 1. Estructura del repositorio

La estructura sigue la sección *Repositorio* del enunciado. Algunos documentos del curso usan otros nombres; esta tabla da la equivalencia:

| Nombre en el enunciado o la rúbrica | Aquí |
|---|---|
| `proyecto/`, `proyecto/README.md` | `proyecto_final/` (este repositorio), `README.md` |
| `modelado/pipeline_proyecto.py` | `src/pipeline.py` (la API lo **importa**, no lo copia) |
| `dbt/`, `spark/` | `dbt/` (Silver, Gold y tests) y `spark/` (job de la OBT), ambos del PSet #2 |
| `kestra/ingesta.yml` | `kestra/ingesta.yml` orquesta los flujos del PSet #2, que están en `kestra/flows/` |
| `modelado/test_pipeline_proyecto.py` | `tests/test_pipeline.py` |
| `servicio/` (`api.py`, `test_api.py`, `Dockerfile`, `requirements.txt`, script que exporta el modelo) | `api/` (`main.py`, `Dockerfile`, `requirements.txt`), `tests/test_contrato.py` y `tests/test_comportamiento.py`, y `scripts/preparar_fixtures.py`, que exporta el modelo de prueba desde MLflow |
| Sección "Cómo correr el servicio" | [Sección 6](#6-la-api-cómo-correr-el-servicio) más los pasos 4 y 5 |
| Notebook de `monitoreo/` (simulación de deriva y umbral) | `notebooks/07_analisis_monitoreo.ipynb` y `monitoreo/calibrar_umbrales.py`; ver `monitoreo/README.md` |
| `docs/resultados_tecnico.pdf`, `docs/resultados_ejecutivo.pdf` | Mismos nombres |
| `docs/decision_modelo.md` | Mismo nombre: versión y `run_id` servidos |

```
proyecto_final/
├── docker-compose.yml        Kestra, Spark, MLflow, API y tablero con un solo comando
├── .env.example              plantilla de variables (el .env real nunca se sube)
├── requirements.txt          versiones fijadas (notebooks y scripts)
├── requirements-dev.txt      pytest y httpx para las pruebas
├── .github/workflows/        ci.yml (pruebas en cada push y PR) y cd.yml (imagen a GHCR)
├── kestra/
│   ├── ingesta.yml           mes nuevo: viajes → dbt → Spark (usa los flujos del PSet #2)
│   ├── produccion_lotes.yml  por lote: predecir con la API → monitoreo
│   ├── monitoreo.yml         métricas, deriva y alertas; si toca, llama a reentrenamiento
│   ├── reentrenamiento.yml   entrenar challenger → regla → pausa de aprobación → promover o rechazar
│   ├── flows/                flujos del PSet #2 (GBFS, viajes, carga inicial, transformación)
│   ├── scripts/              imagen de ingesta del PSet #2
│   └── importar_flows.sh     importa todos los flujos a Kestra
├── dbt/                      modelos Silver/Gold, tests y seeds (PSet #2)
├── spark/                    job de la OBT (PSet #2)
├── src/
│   ├── datos.py              lectura de la OBT y escritura en ECOBICI.PRODUCCION
│   ├── pipeline.py           features y pipeline del modelo (PSet #3); lo usan la API y el reentrenamiento
│   ├── reentrenar.py         entrenar, promover, rechazar y rollback
│   └── lotes.py              definición de los 10 lotes y de la deriva inducida
├── notebooks/                01–05 del PSet #3 y 06–07 de este PSet
├── api/                      FastAPI: main.py, esquemas.py, modelo.py, decision.py, registro.py, Dockerfile
├── monitoreo/                deriva.py (PSI, KS, chi²), alertas.py, umbrales.json y su calibración
├── tablero/                  Streamlit con el monitoreo lote a lote y un panel en vivo de la API
├── tests/                    pruebas de contrato, modelo, comportamiento, respaldo, pipeline, deriva, alertas y lotes
├── scripts/                  producción (preparar/predecir/monitorear/exportar), restaurar MLflow, demos
├── sql/produccion.sql        tablas de ECOBICI.PRODUCCION
├── mlflow/, docker/          imágenes de MLflow y de las tareas de Kestra
└── docs/                     memo, presentación, despliegue, criterio de retirada, cambios y evidencia en CSV
```

La evidencia exportada a `docs/` consta de los siguientes archivos:

- `predicciones.csv`: una fila por predicción, 1.96 M filas. Incluye 6 filas sin `lote_id` de las pruebas manuales de respaldo y rollback.
- `trazabilidad_ejemplo.csv`: 1 107 filas con todas las columnas de `PREDICCIONES` (`id_prediccion`, `run_id`, latencia…), para rastrear una predicción hasta su modelo.
- `monitoreo.csv`.
- `alertas.csv`.
- `corridas.csv`: todas las corridas de MLflow.
- `reentrenamientos.csv`: las corridas con `fase = reentrenamiento`.
- `reentrenamientos_snowflake.csv`: la decisión humana de cada reentrenamiento.
- `simulacion_reentrenamiento_octubre.csv`.
- `contrafactual_modelos.csv`.

## 2. Requisitos

- **Docker Desktop.** Asígnale al menos 8 GB de memoria.
- **Una cuenta de Snowflake.** El trial gratuito alcanza.
- **Python 3.12.** Solo hace falta para las pruebas, los notebooks y los scripts que corren fuera de Docker.
- **Git Bash en Windows**, o cualquier terminal con `sh`. Los comandos de abajo están en bash.

> **Git Bash en Windows:** antepón `MSYS_NO_PATHCONV=1` a los `docker compose exec` que reciben rutas que empiezan con `/`, como `/app/...`. Sin eso, Git Bash convierte la ruta en una de Windows y el comando falla.

## 3. Variables de entorno y Snowflake

### 3.1 Preparar Snowflake (una sola vez)

En Snowsight abre **Projects → Worksheets → `+`** y ejecuta esto con **Run All**:

```sql
USE ROLE ACCOUNTADMIN;
CREATE WAREHOUSE IF NOT EXISTS WH_PSET2
  WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;
CREATE DATABASE IF NOT EXISTS ECOBICI;
CREATE SCHEMA IF NOT EXISTS ECOBICI.BRONZE;
CREATE SCHEMA IF NOT EXISTS ECOBICI.SILVER;
CREATE SCHEMA IF NOT EXISTS ECOBICI.GOLD;
CREATE SCHEMA IF NOT EXISTS ECOBICI.OBT;
-- tope de gasto: suspende el warehouse al llegar a 40 créditos
CREATE OR REPLACE RESOURCE MONITOR RM_PSET2
  WITH CREDIT_QUOTA = 40 FREQUENCY = MONTHLY START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 80 PERCENT DO NOTIFY ON 100 PERCENT DO SUSPEND;
ALTER WAREHOUSE WH_PSET2 SET RESOURCE_MONITOR = RM_PSET2;
```

El esquema `ECOBICI.PRODUCCION` y sus tablas (`sql/produccion.sql`) se crean solos la primera vez que corre `produccion_lotes` con `preparar = true`.

### 3.2 Archivo `.env`

```bash
cp .env.example .env
```

Completa estos valores en `.env`. El archivo está en `.gitignore` y **nunca** se sube.

| Variable | Para qué |
|---|---|
| `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE` | Conexión a Snowflake. El account se obtiene con `SELECT CURRENT_ORGANIZATION_NAME() \|\| '-' \|\| CURRENT_ACCOUNT_NAME();` |
| `KESTRA_ADMIN_EMAIL`, `KESTRA_ADMIN_PASSWORD` | Usuario admin de Kestra; ver el paso 4. |
| `ADMIN_TOKEN` | Token que piden `POST /respaldo` y `POST /recargar`. Lo eliges tú. |
| `REGISTRO_DESTINO` | Dónde guarda la API cada predicción y solicitud: `snowflake`, `archivo` o `ninguno`. |
| `MODO_RESPALDO` | `1` arranca la API respondiendo con la línea base, sin el modelo. |
| `PSET_HILOS`, `SPARK_WORKER_*`, `PUERTO_*` | Recursos y puertos. Cámbialos si un puerto está ocupado. |
| `GEMINI_API_KEY` | Solo para el notebook 03 (candidato por prompting de un LLM). |

Docker Compose lee el `.env` **al crear** cada contenedor. Si cambias un valor con el stack arriba, recrea el servicio, por ejemplo `docker compose up -d kestra`; reiniciarlo no basta.

## 4. Levantar la infraestructura

```bash
# 1) almacén de MLflow (registry con los modelos). No vive en git: se baja del release mlflow-estado
python scripts/restaurar_mlflow.py                   # estado final: champion = v4
# python scripts/restaurar_mlflow.py --estado inicial  # estado del PSet #3: champion = v1, para repetir la simulación

# 2) imágenes que usan las tareas de Kestra (ingesta, dbt, tareas de producción)
docker compose --profile herramientas build

# 3) todo el stack
docker compose up -d
```

La imagen de la API se baja de GHCR (`ghcr.io/dmt-155lbs/proyecto-final-api:latest`, la publica `cd.yml`). Para construirla localmente usa `docker compose build api`.

| Servicio | URL |
|---|---|
| Kestra | http://localhost:8085 |
| MLflow | http://localhost:5000 |
| API (docs interactivas) | http://localhost:8000/docs |
| Tablero | http://localhost:8501 |
| Spark master | http://localhost:8086 |

**Primer arranque de Kestra:**
1. Abre http://localhost:8085 y crea el usuario admin con los **mismos** `KESTRA_ADMIN_EMAIL` y `KESTRA_ADMIN_PASSWORD` del `.env`.
2. Importa los flujos:

```bash
MSYS_NO_PATHCONV=1 docker compose exec kestra sh /app/proyecto/importar_flows.sh
```

Esto crea los namespaces `proyecto.ingesta` y `proyecto.transformacion` (PSet #2) y `proyecto.produccion` (PSet #4). Los triggers programados del PSet #2 vienen **desactivados** (`disabled: true`), para que nada corra solo contra Snowflake. Para recolectar el GBFS en vivo, actívalos en la UI.

## 5. Orden de ejecución completo (desde cero)

Cada paso indica qué produce y cómo verificarlo. Los pasos 1 a 3 rehacen el PSet #2, los pasos 4 y 5 el PSet #3, y del 6 en adelante es este PSet.

### Paso 1 — Fuente → Raw → Bronze (Kestra)

| Flujo (`proyecto.ingesta`) | Qué hace |
|---|---|
| `carga_inicial_viajes` | Carga 12 meses de CSV de viajes de Ecobici (sep-2025 a ago-2026) a `BRONZE.RAW_VIAJES`. Se lanza a mano una vez y tarda cerca de una hora. |
| `viajes_mensual` | Carga un mes más, con el input `periodo = AAAA-MM`. |
| `gbfs_snapshot`, `gbfs_copy` | Toman una foto del feed GBFS cada 2 min y la llevan a `BRONZE.RAW_GBFS` cada hora. |

El historial del GBFS no se puede volver a descargar: el feed solo da el estado actual. El que usa el proyecto se capturó cada 2 minutos y se cargó con `scripts/cargar_gbfs_historico.py`, que explica en su encabezado de dónde viene la captura.

### Paso 2 — Silver → Gold (dbt) y OBT (Spark)

En Kestra lanza **Flows → `proyecto.transformacion.transformacion` → Execute**. A mano sería así:

```bash
MSYS_NO_PATHCONV=1 docker compose run --rm dbt build                          # Silver + Gold + tests
MSYS_NO_PATHCONV=1 docker compose exec spark sh /opt/proyecto/spark/submit_obt.sh   # OBT
```

Verificación: `SELECT COUNT(*), MAX(fecha) FROM ECOBICI.OBT.OBT_ESTACION_VENTANA;`

### Paso 3 — Mes nuevo de punta a punta

```
Kestra → proyecto.produccion.ingesta → Execute (periodo = 2026-11)
```

Encadena `viajes_mensual` y luego `transformacion`. Así entró noviembre: la OBT pasó a llegar hasta 2026-11-30, con 1 964 160 filas nuevas (682 × 96 × 30).

### Paso 4 — Features y modelo (notebooks 01–05, PSet #3)

```bash
python -m venv .venv && .venv/Scripts/activate      # en Linux/Mac: source .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt
```

| Notebook | Contenido |
|---|---|
| `01_eda` | Exploración de la OBT. |
| `02_features` | Features y la validación temporal. |
| `03_baseline_candidatos` | Líneas base y candidatos, incluido uno por prompting de un LLM. |
| `04_tuning` | Optuna. |
| `05_seleccion` | Elección del champion y registro en MLflow. |

Los notebooks leen la OBT con `src.datos.cargar_obt()`, que la guarda en caché en `data/obt.parquet`, y registran en MLflow (http://localhost:5000). Las corridas originales del PSet #3 se hicieron con el 100 % de los datos en un servidor; ver `scripts/v2/README.md`. Su resultado es el registry que baja `restaurar_mlflow.py --estado inicial`.

### Paso 5 — La API sirve el champion

```bash
curl http://localhost:8000/salud
curl http://localhost:8000/modelo          # versión, alias y run_id del modelo cargado
```

La API carga `models:/ecobici-modelo@champion` y revisa el alias cada 30 s, así que una promoción o un rollback no requieren reconstruir la imagen. Ver la [sección 6](#6-la-api-cómo-correr-el-servicio).

### Paso 6 — Simulación de producción (Kestra)

```
Kestra → proyecto.produccion.produccion_lotes → Execute (preparar = true la primera vez)
```

1. `preparar = true` crea `ECOBICI.PRODUCCION` y materializa los 10 lotes (`LOTES_ENTRADA` y `LOTES_TARGET`) desde la OBT, aplicando la deriva de `src/lotes.py`.
2. Por cada lote, `predecir` manda las filas a `POST /predecir_lote`. La API guarda cada predicción en `PREDICCIONES`, con versión y `run_id`.
3. Luego corre el subflujo `monitoreo`, que calcula métricas de sistema, modelo, datos y deriva del lote *k* y el desempeño del lote *k−1*, cuyo target ya llegó. Escribe en `MONITOREO` y `ALERTAS`.
4. Si el costo 3:1 supera el umbral en 2 lotes seguidos, `monitoreo` llama a `reentrenamiento`.
5. `reentrenamiento` entrena el challenger (`src/reentrenar.py entrenar`) y aplica la regla de promoción.
6. Si la regla recomienda promover, el flujo se **pausa** hasta que un humano decide en Kestra: **Executions → la ejecución PAUSED → Resume**, con `aprobar` y un `comentario`.
7. Al aprobar, el challenger pasa a `champion`, el anterior queda con el alias `anterior` y la API lo toma en ≤ 30 s.

El reentrenamiento también corre una vez al mes por calendario (trigger del flujo).

### Paso 7 — Evidencia y análisis

```bash
python scripts/produccion/exportar_evidencia.py --dir docs
python scripts/contrafactual_modelos.py           # costo de v1, v3 y v4 en L07–L10
python scripts/simulacion_octubre.py              # elección de la estrategia de reentrenamiento (~1 h)
```

Después ejecuta `notebooks/06_simulacion_produccion.ipynb` y `notebooks/07_analisis_monitoreo.ipynb` (Restart → Run All). Solo leen los CSV de `docs/` y `monitoreo/`. El tablero (http://localhost:8501) muestra lo mismo lote a lote, leyendo de `ECOBICI.PRODUCCION`.

## 6. La API (cómo correr el servicio)

**Contenedor.**
- `docker compose up -d api` baja la imagen publicada en GHCR.
- `docker compose build api && docker compose up -d api` la construye desde `api/Dockerfile`.
- Con MLflow arriba (paso 4), el servicio carga `models:/ecobici-modelo@champion`. Con el almacén final es la v4; con `--estado inicial`, la v1 del PSet #3.
- `GET /modelo` muestra la versión y el `run_id` servidos.

| Endpoint | Qué hace |
|---|---|
| `GET /salud` | Estado: `ok` o `degradado` (si está en respaldo). Indica si hay modelo cargado. |
| `GET /modelo` | Nombre, versión, alias y `run_id` del modelo en uso. |
| `POST /predecir` | Una fila: predicción y decisión de reposición. |
| `POST /predecir_lote` | Hasta 20 000 filas: el patrón batch. |
| `GET /metricas` | Latencia p50/p95, tasas 4xx/5xx, disponibilidad y alertas del servicio. |
| `POST /respaldo` | Interruptor de respaldo. Pide el header `X-Token`. |
| `POST /recargar` | Fuerza recargar el alias `champion`. Pide el header `X-Token`. |

**Petición de ejemplo** (`api/ejemplo_peticion.json`):

```bash
curl -X POST http://localhost:8000/predecir -H "Content-Type: application/json" -d @api/ejemplo_peticion.json
```
```json
{"id_prediccion":"…","estacion_codigo":"001","fecha":"2026-11-18","franja_key":32,
 "salidas_previstas_60m":24.0489,"decision":"reponer","bicis_a_reponer":22,
 "inventario_proyectado":-18.049,"version_modelo":"4","respaldo":false,"latencia_ms":44.3}
```

Una entrada inválida recibe **422** con los campos señalados, nunca un error del modelo. Por ejemplo, si falta `hora`:

```json
{"error":"entrada_invalida","campos":["hora"],"detalle":[{"campo":"hora","mensaje":"Field required","tipo":"missing"}]}
```

El esquema (`api/esquemas.py`) también rechaza:
- campos que no existen;
- categorías fuera de catálogo;
- conteos fuera de rango;
- calendarios incoherentes, como una `hora` que no corresponde a `franja_key` o un `dia_semana` distinto al de la `fecha`.

**Regla de decisión** (`api/decision.py`, del PSet #1): se repone si `bicis_disponibles − salidas_previstas_60m < 10 % de la capacidad`. En ese caso se reponen `ceil(10 % · capacidad − proyectado)` bicis.

**Respaldo y rollback.** `scripts/verificar_respaldo_rollback.py` prueba ambos contra el servicio en marcha y deja todo como estaba:

```bash
python scripts/verificar_respaldo_rollback.py respaldo        # interruptor ON → responde la línea base → OFF
python scripts/verificar_respaldo_rollback.py rollback --a 3  # alias champion → v3, recarga, y regresa
```

- **Respaldo:** también se activa con `MODO_RESPALDO=1`, o solo si el modelo no carga. La línea base es el perfil estacional por estación × día × franja (`api/respaldo/perfil_estacional.joblib`).
- **Rollback a mano:** `python -m src.reentrenar rollback --version 3`. Mueve el alias, y la API lo toma en ≤ 30 s o al instante con `POST /recargar`.
- **Cuándo retirar el modelo:** `docs/criterio_retirada.md`.

## 7. Pruebas, CI y CD

```bash
pip install -r api/requirements.txt -r requirements-dev.txt
python -m pytest -q          # 68 pruebas, ~10 s, sin Snowflake ni MLflow
```

Las pruebas usan datos escritos a mano y un modelo de prueba en `tests/fixtures/` (el champion v1 serializado), así que no dependen de nada fuera del repositorio:

- `test_contrato.py`: entrada válida e inválida, 422 con campos.
- `test_modelo.py`: el modelo carga, la firma coincide y las métricas son las registradas en MLflow.
- `test_comportamiento.py`: monotonía, invariancias y latencia.
- `test_respaldo.py`: interruptor, caída del modelo y token.
- También hay pruebas del pipeline, la deriva, las alertas y los lotes.

| Workflow | Qué hace |
|---|---|
| `.github/workflows/ci.yml` | En cada push y PR: instala las versiones fijadas, construye la imagen de la API, corre `pytest` y hace un smoke test del contenedor. |
| `.github/workflows/cd.yml` | Cuando CI pasa en `main`: publica la imagen en `ghcr.io/dmt-155lbs/proyecto-final-api` con los tags `:<sha>` y `:latest`. Para fijar una versión usa `API_IMAGEN=…:<sha>` en el `.env`. |

## 8. Problemas conocidos

- **Kestra responde 401 al importar flujos.** El usuario de la UI no coincide con el `.env`, o el contenedor se creó antes de cambiarlo. Usa los mismos valores en los dos lados y corre `docker compose up -d kestra`.
- **Kestra no encuentra un script.** Las tareas de producción corren en la imagen `ecobici-tareas` con rutas absolutas (`/app/scripts/...`). Si cambias código en `src/`, `monitoreo/` o `scripts/`, reconstruye la imagen con `docker compose --profile herramientas build tareas`.
- **Snowflake en pausa.** Si el resource monitor suspendió el warehouse, los flujos fallan al conectar. Revisa **Admin → Cost management**.
- **Peso del repositorio.** `docs/predicciones.csv` pesa unos 86 MB. La tabla completa, con `run_id`, latencia y timestamps, queda en `ECOBICI.PRODUCCION.PREDICCIONES` y se regenera con `exportar_evidencia.py`.
