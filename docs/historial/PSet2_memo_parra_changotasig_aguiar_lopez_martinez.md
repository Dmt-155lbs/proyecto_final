---
title: "PSet #2 — Pipeline de datos end-to-end: Ecobici CDMX"
subtitle: "Fundamentos de Ciencia de Datos: End to End"
---

**Integrantes:** Anthony Aguiar, Diego Changotasig, Marcos López, Daniel Martínez, Diego Parra.

**Proyecto:** rebalanceo predictivo de cicloestaciones de Ecobici (PSet #1).
El pipeline alimenta un modelo que predice salidas y llegadas por estación en
ventanas de 15 minutos y las combina con el inventario en vivo para anticipar
qué estaciones quedarán vacías o llenas.

**Repositorio:** https://github.com/Dmt-155lbs/PSet2-Ecobici-Pipeline — código,
flows, modelos, README reproducible y documentación ampliada en `docs/`.

# 1. Arquitectura

![Arquitectura implementada](img/arquitectura.png)

Kestra orquesta la ingesta desde dos fuentes hacia la capa **Bronze** de
Snowflake. dbt transforma Bronze en **Silver** (limpieza) y **Gold** (star
schema), y ejecuta los tests. Spark lee Gold, construye la **OBT** y la escribe
de vuelta en Snowflake. Kestra, Spark (master + worker), Postgres (metadatos de
Kestra) y dbt corren en `docker-compose.yml`; Snowflake es el único componente
en la nube.

Dos decisiones estructurales. Primero, **hay dos motores de cómputo**: dbt no
procesa datos, genera SQL que ejecuta Snowflake; Spark sí procesa, y se usa para
la OBT. Segundo, **cada task de Kestra corre en su propio contenedor** (task
runner de Docker), con una imagen que trae Python y el conector de Snowflake.

# 2. Ingesta

| | Viajes históricos | Disponibilidad en vivo (GBFS) |
|---|---|---|
| Fuente | CSV mensuales, portal de datos abiertos de Ecobici | `station_status.json`, `station_information.json` |
| Granularidad | Un registro por viaje | Una respuesta JSON con las 677 estaciones |
| Volumen | ~1,6 M viajes y ~95 MB por mes | ~680 filas por snapshot |
| Frecuencia de la fuente | Mensual, con ~1 mes de retraso | Se sobrescribe cada 10 s (`ttl`) |
| Trigger | `Schedule` día 10, 05:00 | `Schedule` cada 2 min + carga cada hora |
| Destino Bronze | `RAW_VIAJES` (todo `VARCHAR`) | `RAW_GBFS` (`PAYLOAD VARIANT`) |

**Proceso de carga.** Los viajes se descargan, se suben con `PUT` a un stage
interno y se cargan con `COPY INTO`, el patrón nativo de Snowflake para archivos
grandes. Bronze conserva el dato original: todas las columnas como texto y solo
tres metadatos agregados (`_PERIODO`, `_ARCHIVO_ORIGEN`, `_INGESTADO_EN`).

**El nombre de los archivos no es predecible.** Entre 2010 y 2026 Ecobici usó
ocho patrones distintos (`2013-01.csv`, `2010-02-feb.csv`,
`ecobici_2024_enero.csv`, `202209.csv`, `public_data_web_2026-08_2.csv`…). No se
puede armar la URL con una plantilla: un script lee el índice del portal y
resuelve cada período a su URL real. Resuelve los 199 archivos publicados.

**La ingesta de GBFS no despierta el warehouse.** Snowflake factura un mínimo de
60 segundos por cada reanudación. Insertar cada 2 minutos serían ~720
reanudaciones diarias (~12 créditos/día): el trial se agotaría en dos semanas.
`PUT` a un stage no usa warehouse; un `COPY INTO` por hora hace la carga real.

**Retries.** Se configuran según la falla esperable de cada tarea: constante de
3 intentos cada 10 s para el feed GBFS (un 5xx momentáneo), exponencial de 4
intentos entre 30 s y 10 min para la descarga de 95 MB (un corte de red). El
retry cubre fallas transitorias; un error de código falla igual en cada intento,
por eso las transformaciones solo reintentan una vez.

**Backfill.** El período a cargar se deriva de
`{{ trigger.date ?? execution.startDate }}`, no de la fecha de hoy. En una
ejecución programada `trigger.date` es la fecha del schedule; en un backfill,
Kestra reejecuta el trigger con cada fecha pasada y la misma expresión resuelve
el mes correcto. El histórico de 12 meses (sep-2025 a ago-2026) se cargó con un
flow `ForEach` secuencial y septiembre de 2026 con el flow mensual (13 meses en total). Se verificó además el backfill nativo de Kestra sobre
la ejecución programada del 10-ago-2026: resolvió el período `2026-07`, recargó
1.493.484 filas (las mismas que había) y disparó automáticamente el flow de
transformación. Retry y backfill son mecanismos distintos: el primero repite un
intento fallido *ahora*; el segundo recupera ejecuciones que *nunca ocurrieron*.

**Idempotencia.** Cada carga borra las filas de su período antes del `COPY`, y
la llave del viaje se deriva de sus propios datos. Reejecutar un backfill N veces
deja exactamente el mismo resultado.

# 3. Calidad de datos

Diagnóstico sobre **20.264.648 viajes** antes de transformarlos. Diagnóstico y
limpieza están separados: `int_viajes_calidad` agrega una bandera por regla sin
limpiar nada, `int_viajes` aplica las decisiones y `rpt_calidad_viajes` resume la
evidencia. **Principio:** un viaje se elimina solo si el evento no pudo ocurrir o
está contado dos veces; si es real y un atributo está mal, se corrige el atributo.

| Dim. | Problema | Evidencia | Acción | Justificación |
|----|------|----|-----|------|
| Precisión | Duplicados exactos y lógicos (bici + segundo) | 0 y 0 | Test permanente | Se verificó, no se asumió |
| Completitud | Género `?` | 610.494 (3,01%) | `?` → `NULL`; se conserva el viaje | Faltante disfrazado; es MAR (abajo) |
| Completitud | Edad escrita como texto `NULL` | 613 | → `NULL` | Faltante disfrazado |
| Consistencia | Edad como decimal (`41.0`) | 5.960.272 (29,4%) | Cast explícito con `TRY_TO_NUMBER` | El publicador cambió el formato en jun-2026 |
| Consistencia | GBFS en UTC, viajes en hora local | Todo el feed | `CONVERT_TIMEZONE` | Evita 6 h de desfase en los cruces |
| Validez | Duración < 1 min | 2.449 (0,012%) | Eliminar | Falso arranque, no demanda |
| Validez | Salida anterior al mes del archivo | 167 | Eliminar | Reingreso de bici: un caso salió en 2022 y llegó en 2025 |
| Validez | Duración > 24 h | 659 | Conservar y marcar | El movimiento ocurrió |
| Validez | Edad fuera de 16–90 (125, 143…) | 281 | → `NULL` | No se imputa con la media |
| Validez | Código con guion (`271-272`) | 712.550 (3,5%) | Conservar | Es una estación doble real de 74 anclajes |
| Validez | Estación fuera del catálogo | 842 retiros / 1.335 arribos | Conservar y marcar | Estaciones `Temporal 1–4` y depósito `1000` |
| Validez | Capacidad en vivo ≠ catálogo | 162 de 39.266 snapshots; 7 estaciones, ±1 anclaje | Test en *warn* | El catálogo tarda en reflejar un anclaje fuera de servicio |

**El género falta por una razón.** Si el `?` fuera MCAR, su proporción sería
estable. No lo es: 3,51% en fin de semana contra 2,89% entre semana; 2,73% en el
pico de la mañana contra 3,08% el resto del día; y los usuarios con `?` son más
jóvenes (31,5 contra 34,7 años). Depende de variables observadas: es **MAR**,
consistente con usuarios ocasionales que no completan su perfil. Eliminar esos
viajes habría sesgado la muestra hacia los commuters y subrepresentado el uso
recreativo. Por eso se conserva el viaje y solo el atributo pasa a `NULL`.

**La edad cambió de formato en junio de 2026.** De septiembre a mayo, 0% de las
edades es decimal; de junio a septiembre, 100%. Es un cambio del sistema de Ecobici.
Bronze guarda todo como texto y cada cast en staging es explícito, para no
depender de la inferencia automática de tipos.

**Resultado:** 20.264.648 → **20.262.032** filas. Se eliminaron exactamente 2.616
(0,013%): los falsos arranques y los reingresos. Cada regla verificada quedó como
test de dbt, así que un mes futuro que la viole detiene el pipeline.

# 4. Transformaciones y modelado

| Capa | Dónde | Qué contiene |
|---|---|---|
| Bronze | Kestra | Dato crudo e intacto |
| Silver — staging | dbt, `stg_*` | Renombrar y tipar. Cero lógica de negocio |
| Silver — intermediate | dbt, `int_*` | Diagnóstico de calidad, limpieza, unión de fuentes |
| Gold | dbt, `dim_*` / `fct_*` | Star schema |

Todo modelo lee de otro con `ref()`; solo staging lee Bronze, con `source()`.
Staging normaliza además dos inconsistencias de representación: la zona horaria
(GBFS en UTC, viajes en hora local de CDMX) y los booleanos que GBFS entrega como
enteros `0/1`.

![Modelo dimensional de la capa Gold](img/modelo_dimensional.png)

**Grain del hecho central.** `fct_flujo_estacion`: **una estación × un día × una
franja de 15 minutos**, con salidas, llegadas y flujo neto. Es exactamente la
unidad de predicción del proyecto. Es **densa**: incluye las franjas sin
actividad con valor cero, porque un modelo de demanda necesita ver los ceros, y
porque solo en una grilla densa un rezago de una fila equivale a 15 minutos.

Hay dos hechos más con dimensiones conformadas: `fct_viajes` (transaccional, un
viaje) y `fct_disponibilidad` (snapshot periódico, una estación por snapshot
GBFS). Comparten `dim_estacion`, `dim_fecha` y `dim_franja`, y por eso flujo e
inventario de la misma estación en la misma franja se cruzan con un join
directo, que es lo que exige el objetivo de negocio:
*inventario proyectado = inventario actual + flujo predicho*. Siguiendo el
umbral del PSet #1, una estación entra en **alerta** cuando su inventario
proyectado queda en ≤ 10% o ≥ 90% de la capacidad; el **estado crítico** que se
mide como resultado es más estricto: 0 bicicletas o 0 anclajes libres, con la
estación en servicio.

`dim_estacion` es SCD tipo 1: el catálogo solo tiene historia desde que empezó
la recolección. La capacidad que cambia en el tiempo vive como medida en
`fct_disponibilidad`, donde Kimball ubica un atributo de estado.

**Tests.** `dbt build` ejecuta 55 tests junto a los 15 modelos y el seed: 54
pasan y el de capacidad física queda en *warn* (ver sección 3), sin detener el
pipeline. Además de `unique`, `not_null` y `relationships` en todas las
llaves, validan reglas del negocio:

| Test | Regla |
|---|---|
| grain único en `fct_flujo_estacion` | Una fila por estación-día-franja |
| `conservacion_de_viajes` | La agregación a franjas no pierde ni duplica viajes |
| `bici_id + retiro_ts` único | Una bici no inicia dos viajes en el mismo segundo |
| `arribo_ts >= retiro_ts` | Nadie llega antes de salir |
| `flujo_neto = llegadas - salidas` | La medida derivada cuadra |
| capacidad (warn) | Bicis + anclajes, disponibles y deshabilitados, = capacidad |

# 5. Spark y OBT

**Grain:** el mismo del hecho central, una estación × día × franja de 15 min.
La OBT agrega en una sola tabla ancha los atributos de las tres dimensiones, la
disponibilidad GBFS resumida a la franja, rezagos (15 min, última hora, mismo
momento ayer y la semana anterior) y los **objetivos de predicción**: salidas y
llegadas en los próximos 30 y 60 minutos. Para cerrar la cadena de flujo a
decisión, incluye además `bicis_al_cierre` (el último snapshot de la franja: el
*inventario actual* de la fórmula), los objetivos de negocio
`y_critica_prox_30m` / `y_critica_prox_60m` (si la estación entra en estado
crítico en las 2 o 4 franjas siguientes) y dos marcas de censura: si la estación
estuvo vacía, sus salidas subestiman la demanda; si estuvo llena, sus llegadas. Los rezagos usan ventanas de Spark
particionadas por estación y ordenadas por fecha y franja.

**Validación de joins.** Todos los joins son `LEFT` desde el hecho central. El
riesgo es que una dimensión tenga la llave repetida y multiplique filas. El job
lo controla antes y después de unir, y **aborta sin escribir** si algo no cuadra:

1. *Antes:* cada dimensión tiene tantas llaves distintas como filas.
2. *Antes:* la disponibilidad (~7 snapshots por franja) se resume a una fila por
   estación-franja; unir el detalle multiplicaría cada fila por ~7.
3. *Después:* filas de la OBT = filas del hecho; combinaciones de grain distintas
   = filas; suma de salidas idéntica; ninguna fila sin dimensión.

El resultado de cada chequeo queda en `OBT.VALIDACION_OBT`.

| Chequeo (13 meses) | Resultado |
|---|---|
| Filas de la OBT = filas del hecho central | 25.861.440 = 25.861.440 |
| Grain único | 25.861.440 combinaciones distintas |
| Suma de salidas antes y después de los joins | 20.261.932 = 20.261.932 |
| Filas sin su dimensión | 0 |

La OBT tiene 54 columnas y cubre 682 estaciones del 1-sep-2025 al 30-sep-2026.
Los objetivos se verificaron a mano: en la estación `271-272`, el martes
10-mar-2026, la franja 07:00–07:15 tiene `y_salidas_prox_30m = 44`, la suma
exacta de las dos franjas siguientes (34 + 10).

**Star schema u OBT.** Se usa el **star schema** para analizar y auditar: preguntas
como *¿qué estaciones tienen más salidas los lunes en hora pico?* y los tests de
integridad referencial viven ahí. Se usa la **OBT** para entrenar y servir el
modelo: una fila por observación, una columna por variable, sin joins. No
compiten: la OBT se construye desde el star schema.

# 6. Batch vs. streaming

El pipeline es batch; la pieza de GBFS es, con más precisión, **micro-batch sobre
una fuente de polling**. Batch alcanza por cuatro razones:

- **Predecir cada 15 minutos es *batch prediction***, en la distinción de Chip
  Huyen: las predicciones se generan periódicamente, antes de que alguien las
  pida. Nadie espera una respuesta instantánea.
- **GBFS no es un stream:** es una vista materializada que se sobrescribe. Huyen
  indica que una vista materializada se refresca periódicamente o vía change
  stream; una foto cada 2 minutos es el primer patrón.
- **El horizonte tolera la latencia:** una camioneta tarda 20–30 minutos en
  llegar; una predicción de hasta 15 minutos de antigüedad sigue sirviendo.
- **Los viajes se publican una vez al mes.** Ningún motor de streaming acelera un
  archivo que todavía no existe.

El riesgo del micro-batch es la recomputación redundante. Se evita con un modelo
**incremental** de dbt (`int_disponibilidad` procesa solo snapshots nuevos) y con
`PURGE = TRUE` en el `COPY INTO`.

Streaming se justificaría si apareciera un consumidor a demanda (una app que
reserva bicis), si se necesitaran alertas en segundos, si hubiera que detectar
rachas de retiros en minutos (cómputo *stateful*), o si Ecobici publicara un
stream real de eventos. Aun así, se migraría solo esa pieza.

# 7. Limitaciones

1. **Poco solapamiento entre viajes y disponibilidad.** El feed GBFS no tiene
   histórico: solo existe desde que se empezó a recolectar, y la recolección
   estuvo activa durante un periodo corto. Por eso las columnas de inventario y
   de estado crítico de la OBT están vacías en casi todas las filas; se llenan a
   medida que el colector acumula snapshots y Ecobici publica los meses
   correspondientes.
2. **Se modela flujo observado, no demanda real.** Cuando una estación está
   vacía, quien no encontró bicicleta no deja registro: la demanda está censurada
   justo en los momentos críticos.
3. **El rebalanceo es invisible en los viajes.** Las camionetas mueven bicis sin
   generar viajes. Se podrá medir con los snapshots GBFS: un cambio de inventario
   que los viajes no explican es una intervención.
4. **Datos en vivo para inferencia.** En producción el modelo necesita los viajes
   de la última hora, pero los CSV se publican una vez al mes. Habría que derivar
   el flujo reciente de los cambios de inventario de GBFS.
5. **Catálogo actual para viajes pasados.** `dim_estacion` usa el catálogo de hoy.
   Una estación retirada en 2025 aparece sin nombre ni capacidad.
6. **Efectos de borde.** Los archivos se parten por fecha de llegada: el primer y
   el último día del rango cargado tienen salidas parciales.
7. **Seguridad.** Por simplicidad se usa el rol `ACCOUNTADMIN`. En producción
   habría un rol de servicio con permisos mínimos por schema.
