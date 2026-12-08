# Registro de cambios: observaciones y decisiones actualizadas (PSet #1 a #4)

## 1. Observaciones recibidas

| PSet | Observación del profesor | Qué cambiamos | Archivo |
|---|---|---|---|
| #1 | No recibimos observaciones escritas sobre el memo ni el pitch. | Sin corrección pendiente. Las decisiones que cambiaron después se registran en la sección 2. | — |
| #2 | Calificado 100/100, sin observaciones. | Sin corrección pendiente. Se ajustó la integración (sección 3). | — |
| #3 | Sin calificación al momento de la entrega. | Sin corrección pendiente. La versión entregada es la v2 (100 % de los datos); la v1 queda como trazabilidad (tag `v1` del repo del PSet #3). | — |

Si llegan observaciones antes de la defensa, se agregan aquí con el mismo formato.

## 2. Decisiones que cambiaron desde el PSet #1

Cada cambio se actualizó en todo el proyecto: código, documento técnico y presentación.

| Decisión | PSet #1 (propuesta) | Versión final | Por qué cambió | Dónde está |
|---|---|---|---|---|
| Target | Salidas **y** llegadas por estación, más el flujo neto | **Salidas** en los próximos 60 min (`y_salidas_prox_60m`) | El faltante de bicis (estación vacía) es el error que más cuesta y el que define la acción de reponer. Las llegadas se usan solo en el análisis de urgencia del PSet #3. | `src/datos.py` (`TARGET`), `api/decision.py` |
| Horizonte | 30 y 60 min | **60 min**, emitido al cierre de cada franja de 15 min | La OBT trae ambos (`y_*_prox_30m` y `_60m`). Con camionetas que tardan 20–30 min en llegar (memo del PSet #2), 30 min no deja margen para actuar; se modeló un solo horizonte. | `src/pipeline.py`, OBT (`y_*_prox_60m`) |
| Métrica técnica | MAE y RMSE | MAE y RMSE, más **costo asimétrico 3:1** como métrica de selección | Subestimar (bici que sale sin anticiparse) cuesta más que sobreestimar. El modelo final predice el cuantil 0,75. | `src/pipeline.py` (`costo_asimetrico`) |
| Métrica de negocio | % del desequilibrio real capturado por el top-k | **Costo 3:1 por estación-hora** vs línea base, **bicis no anticipadas** y **recall@10** de estaciones que entran en estado crítico | Con el GBFS capturado ya se puede medir el inventario real, que era el riesgo crítico del PSet #1. Así la métrica de negocio mide el evento que importa (quedarse en 0 bicis o 0 anclajes). | `scripts/produccion/monitorear_lote.py`, notebook 06 |
| Umbral de decisión | Top-k por \|flujo neto predicho\| | **Reponer** si el inventario proyectado (`bicis − salidas previstas`) queda bajo el 10 % de la capacidad. El top-k (k = 10 camiones por hora) se ordena por esa urgencia. | Vuelve al umbral de nivel de la idea original, ahora posible porque hay inventario GBFS. Solo se usa el lado bajo (10 %): el modelo registrado predice salidas, y el lado de saturación (90 %) necesitaría un modelo de llegadas en producción. | `api/decision.py` |
| Línea base | Perfil estacional y persistencia | **Perfil estacional** (estación × día × franja, suavizado), más una versión **ajustada al costo** en el PSet #3 v2 | La persistencia no se evaluó como candidato aparte: la demanda reciente entra como feature (`salidas_ultima_hora`) y el perfil ya era una línea base exigente (MAE 1,53 frente a 2,97 de predecir 0). El perfil es "lo que haría un operador sin modelo". | `src/pipeline.py` (`PerfilEstacionalRegressor`), `api/respaldo/` |
| Alcance | 50–80 estaciones si el volumen era excesivo | **Red completa (682 estaciones)** | El pipeline del PSet #2 (Spark + Snowflake) procesa 14 meses de la red completa sin problema. | OBT |
| Supervisión humana | El despachador puede sobrescribir la lista | Se mantiene, y se agrega la **aprobación humana del challenger** antes de cambiar el modelo en producción | Un modelo nuevo cambia a qué estaciones van los camiones. | `kestra/reentrenamiento.yml` |
| Cifras del pitch | Sin cifras de resultado (solo la propuesta) | Se reemplazan por las de la simulación de producción (sección 9 del documento técnico) | Coherencia pedida en el PSet #4. | `docs/PSet4_presentacion_*.pdf` |

## 3. Cambios de integración al unir los PSets en `proyecto_final/`

| Cambio | Por qué | Archivo |
|---|---|---|
| Contenedores e imágenes renombrados de `pset2-*`/`pset3-*` a `ecobici-*`. Un solo `docker-compose.yml` con Kestra, Spark, MLflow, API y tablero. | Un solo comando levanta todo; los nombres viejos chocaban con los contenedores de los PSets anteriores. | `docker-compose.yml`, `kestra/flows/*` |
| MLflow sirve el registry de la v2 del PSet #3 (SQLite) en vez del Postgres de la v1. | La versión servida debe ser el `run_id` elegido en el PSet #3 (champion v1, run `c9d52966…`). | `docker-compose.yml`, `scripts/restaurar_mlflow.py` |
| Se quitó el trigger "tras carga mensual" de `transformacion`. | Ahora `kestra/ingesta.yml` encadena viajes → transformación; con el trigger, la OBT se construía dos veces. | `kestra/flows/transformacion/05_transformacion.yml` |
| Los triggers programados del PSet #2 (GBFS cada 2 min, viajes el día 10, transformación diaria) quedan con `disabled: true`. | En la laptop solo se corre la simulación de noviembre; tenerlos activos gasta créditos de Snowflake. En operación real se activan. | `kestra/flows/*` |
| `src/datos.py`: `conectar()` acepta el esquema y se agregaron `escribir`, `ejecutar` y `consulta_en`. | Las tablas de producción viven en `ECOBICI.PRODUCCION`. | `src/datos.py` |
| Nuevos `src/lotes.py` y `src/reentrenar.py`. | Lotes de la simulación con deriva inducida documentada, y reentrenamiento con la misma preparación del PSet #3. | `src/` |
