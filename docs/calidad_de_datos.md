# Calidad de datos

Diagnóstico sobre **20.264.648 viajes** (septiembre 2025 – septiembre 2026) antes de
transformarlos. Cada cifra sale de `SILVER.RPT_CALIDAD_VIAJES` y se reproduce con
`dbt build`.

## Cómo está organizado

El diagnóstico y la limpieza están separados a propósito:

- **`int_viajes_calidad`** no limpia nada: agrega una bandera booleana por cada
  regla (`dq_*`). Permite medir cada problema con números concretos.
- **`int_viajes`** aplica las decisiones. Cada una es explícita y reversible.
- **`rpt_calidad_viajes`** resume las banderas en una tabla: la evidencia.

**Principio rector:** un viaje se elimina solo si el evento no pudo ocurrir o está
contado dos veces. Si el viaje es real pero un atributo está mal (edad, género),
se corrige el atributo y el viaje se conserva: la salida y la llegada ocurrieron
igual, y son justamente lo que el proyecto necesita contar.

## Resultado

| | Filas |
|---|---|
| Bronze | 20.264.648 |
| Eliminadas | 2.616 (0,013%) |
| Silver (`int_viajes`) | 20.262.032 |

Las 2.616 eliminadas son exactamente 2.449 falsos arranques + 167 reingresos de
bicicleta. Todo lo demás se corrigió o se marcó sin eliminar.

## Problemas encontrados

### Precisión — filas repetidas

| Problema | Evidencia | Acción | Justificación |
|---|---|---|---|
| Duplicados exactos | **0** filas con la misma huella (hash de las 9 columnas originales) | Ninguna | Se verificó en vez de asumirlo |
| Duplicados lógicos: misma bici, mismo segundo de salida | **0** | Ninguna; queda como test permanente | Una bici no puede iniciar dos viajes a la vez |

Que no haya duplicados es un resultado, no una ausencia de análisis: la regla
`bici_id + retiro_ts` único quedó como test de dbt, así que si un mes futuro trae
duplicados, el pipeline se detiene.

**No hay identificador de viaje en los datos abiertos.** Se construye una llave
determinista `md5(bici_id | retiro_ts)`. Al ser determinista, recargar un mes
produce las mismas llaves.

### Completitud — valores faltantes, y por qué faltan

| Problema | Evidencia | Acción | Justificación |
|---|---|---|---|
| Género `?` | **610.494 (3,01%)** | `?` → `NULL`; el viaje se conserva | Es un faltante disfrazado de categoría |
| Edad escrita como texto `NULL` | 613 (0,003%) | → `NULL` | Otro faltante disfrazado |
| Estaciones o bicicleta nulas | 0 | — | — |

**El `?` en género no es aleatorio.** Si fuera MCAR, su proporción sería estable
frente a cualquier otra variable. No lo es:

| Variable observada | `?` en género |
|---|---|
| Entre semana | 2,89% |
| Fin de semana | **3,51%** |
| Pico de la mañana (7–9 h) | **2,73%** |
| Resto del día | 3,08% |
| Edad promedio, género declarado | 34,7 años |
| Edad promedio, género `?` | **31,5 años** |

El faltante depende de variables observadas: sube los fines de semana, fuera del
horario de commute y en usuarios más jóvenes. Es consistente con usuarios
ocasionales que no completaron su perfil. Es **MAR**.

**Consecuencia para la decisión.** Eliminar esos viajes habría sesgado la muestra
hacia los commuters y subrepresentado el uso recreativo de fin de semana, justo
un patrón de demanda que el modelo debe aprender. Por eso el viaje se conserva y
solo el atributo pasa a `NULL`. El género no es una variable del modelo de flujo,
así que no se imputa.

### Consistencia — el mismo dato, representado distinto

| Problema | Evidencia | Acción | Justificación |
|---|---|---|---|
| Edad como decimal (`41.0`) | **5.960.272 (29,4%)** | `TRY_TO_NUMBER(x, 10, 1)` y redondeo | Cambio del publicador: ver abajo |
| Columna renombrada entre meses | `Ciclo_EstacionArribo` vs. `Ciclo_Estacion_Arribo` | Mapeo por alias leyendo la cabecera de cada archivo | Deriva de esquema |
| Zona horaria | GBFS en UTC, viajes en hora de CDMX | `CONVERT_TIMEZONE` en staging | Sin convertir, cada snapshot queda 6 h desfasado |
| Booleanos como enteros en GBFS | `is_renting: 1` | `::int = 1` | Un `VARIANT` entero no se castea directo a `BOOLEAN` |
| Formato de fecha | `DD/MM/YYYY` | Se prueba `DD/MM/YYYY` y luego `YYYY-MM-DD` | **0** fechas quedaron sin reconocer |
| Metadato `_INGESTADO_EN` | Queda en la zona de la cuenta Snowflake (Pacífico, UTC-7), no en UTC | Ninguna (pendiente) | Solo desempata el orden de copias; es consistente dentro de la columna. A futuro: `SYSDATE()` |

**La edad cambió de formato en junio de 2026.** De septiembre 2025 a mayo 2026,
el 0% de las edades viene como decimal; de junio a septiembre 2026, el 100%. No es
ruido: es un cambio en el sistema de Ecobici. No rompía nada visible (`41.0`
parece un número), pero un cast ingenuo a entero lo habría rechazado.

**Nunca se confía en la inferencia automática de tipos.** Bronze guarda todo como
`VARCHAR` y cada cast en staging es explícito, con `TRY_*` para que un valor
malformado quede en `NULL` en vez de detener el pipeline.

### Validez — valores que violan una regla del negocio o de la física

| Problema | Evidencia | Acción | Justificación |
|---|---|---|---|
| Duración menor a 1 minuto | **2.449 (0,012%)** | Eliminar | Desanclar y volver a anclar no es demanda: es un falso arranque |
| Salida anterior al mes del archivo | **167 (0,001%)** | Eliminar | Reingreso de una bici al sistema, no un viaje |
| Duración mayor a 24 h | 659 (0,003%) | Conservar, marcar `es_duracion_atipica` | El movimiento ocurrió |
| Edad fuera de 16–90 | 281 (0,001%): 125, 143, 103… | → `NULL` | No se imputa con la media |
| Estación doble (`271-272`) | **712.550 (3,5%)** | Conservar sin cambios | Existe en el catálogo GBFS con 74 anclajes |
| Estación ausente del catálogo | 842 retiros, 1.335 arribos | Conservar, marcar | Son estaciones temporales y un depósito |
| Llegada antes que salida | 0 | — | Queda como test permanente |
| Capacidad en vivo distinta del catálogo | 162 de 39.266 snapshots (0,4%), 7 estaciones, siempre ±1 anclaje | Test en *warn*, no detiene el pipeline | El catálogo tarda en reflejar un anclaje que sale o vuelve a servicio |

**El caso extremo que motivó la regla de período.** Un registro sale el
**28/08/2022** y llega el **28/11/2025** a la estación `1000`: 3,25 años. No es un
viaje, es una bicicleta que reingresó al sistema. Un archivo se parte por fecha
de llegada, así que una salida del día anterior al mes es legítima (cruce de
medianoche); una salida anterior a eso no pertenece al período.

**`271-272` parecía un error y no lo es.** Un código con guion en un campo que
suele tener tres dígitos se ve como basura de captura. Al cruzarlo con el
catálogo GBFS resultó ser *"CE-271-272 Jesús García - Carlos J. Meneses"*, una
estación doble de 74 anclajes. Hay 12 estaciones así. Detectar un valor raro no
justifica eliminarlo.

**Las estaciones "desconocidas" tienen nombre:** `Temporal 1` a `Temporal 4`
(provisionales) y `1000` (depósito). No aparecen en el catálogo de hoy porque el
catálogo es actual, pero los viajes ocurrieron. Se conservan con atributos nulos
en `dim_estacion`, para que la integridad referencial se mantenga.

**Por qué no se imputa la edad con la media.** Concentra valores artificialmente
en el centro, reduce la varianza real y oculta extremos legítimos. Con 281 casos
de 20,3 millones, cualquier imputación agrega más distorsión que información.

## Reglas convertidas en tests

Cada regla que se verificó quedó como test de dbt: si un mes futuro la viola,
`dbt build` falla y la OBT no se reconstruye.

| Regla | Test |
|---|---|
| Nadie llega antes de salir | `expresion_verdadera: arribo_ts >= retiro_ts` |
| Sin falsos arranques en Gold | `expresion_verdadera: duracion_minutos >= 1` |
| Una bici, un viaje por segundo | `combinacion_unica: bici_id, retiro_ts` |
| Bicis + anclajes = capacidad | `capacidad_cuadra_con_catalogo` (warn) |
| La agregación no pierde viajes | `conservacion_de_viajes` |
