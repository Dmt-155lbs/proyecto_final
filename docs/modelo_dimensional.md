# Modelo dimensional (capa Gold)

## Diagrama

```mermaid
erDiagram
    DIM_ESTACION ||--o{ FCT_FLUJO_ESTACION : "estacion_key"
    DIM_FECHA    ||--o{ FCT_FLUJO_ESTACION : "fecha_key"
    DIM_FRANJA   ||--o{ FCT_FLUJO_ESTACION : "franja_key"

    DIM_ESTACION ||--o{ FCT_VIAJES : "estacion_retiro_key"
    DIM_ESTACION ||--o{ FCT_VIAJES : "estacion_arribo_key"
    DIM_FECHA    ||--o{ FCT_VIAJES : "fecha_retiro_key"
    DIM_FRANJA   ||--o{ FCT_VIAJES : "franja_retiro_key"
    DIM_PERFIL_USUARIO ||--o{ FCT_VIAJES : "perfil_key"

    DIM_ESTACION ||--o{ FCT_DISPONIBILIDAD : "estacion_key"
    DIM_FECHA    ||--o{ FCT_DISPONIBILIDAD : "fecha_key"
    DIM_FRANJA   ||--o{ FCT_DISPONIBILIDAD : "franja_key"

    FCT_FLUJO_ESTACION {
        string estacion_key FK
        int    fecha_key FK
        int    franja_key FK
        int    salidas
        int    llegadas
        int    flujo_neto
    }
    FCT_VIAJES {
        string viaje_id PK
        string bici_id "dimension degenerada"
        string estacion_retiro_key FK
        string estacion_arribo_key FK
        int    fecha_retiro_key FK
        int    franja_retiro_key FK
        string perfil_key FK
        float  duracion_minutos
        bool   es_duracion_atipica
    }
    FCT_DISPONIBILIDAD {
        string estacion_key FK
        int    fecha_key FK
        int    franja_key FK
        ts     snapshot_ts
        int    bicis_disponibles
        int    anclajes_disponibles
        int    capacidad_en_snapshot
        bool   es_critica
    }
    DIM_ESTACION {
        string estacion_key PK
        string estacion_codigo
        string nombre
        float  latitud
        float  longitud
        int    capacidad_actual
        string tamano
        bool   es_estacion_doble
    }
    DIM_FECHA {
        int    fecha_key PK
        date   fecha
        int    dia_semana
        bool   es_fin_de_semana
        bool   es_feriado
        bool   es_dia_laboral
    }
    DIM_FRANJA {
        int    franja_key PK
        time   hora_inicio
        int    hora
        string periodo_del_dia
        bool   es_hora_pico
    }
    DIM_PERFIL_USUARIO {
        string perfil_key PK
        string genero
        string rango_edad
    }
```

## Grain de cada hecho

| Hecho | Tipo (Kimball) | Grain | Filas (13 meses) |
|---|---|---|---|
| **`fct_flujo_estacion`** | Snapshot periódico | **1 estación × 1 día × 1 franja de 15 min** | ~25,9 millones |
| `fct_viajes` | Transaccional | 1 viaje | ~20,3 millones |
| `fct_disponibilidad` | Snapshot periódico | 1 estación × 1 snapshot GBFS (~2 min) | Crece ~490 mil/día |

**`fct_flujo_estacion` es el hecho central** porque su grain es exactamente la
unidad de predicción del proyecto: *¿cuántas bicis saldrán y llegarán a esta
estación en esta ventana de 15 minutos?*

Es **densa**: tiene una fila por cada combinación estación-día-franja, incluso
cuando no hubo actividad (salidas = llegadas = 0). Un modelo que predice demanda
necesita ver los ceros; si solo existieran las franjas con actividad, nunca
aprendería que a las 3 de la mañana no pasa nada. Además, la densidad es lo que
permite que un rezago de "1 fila" signifique exactamente "15 minutos antes".

## Decisiones de diseño

**Tres hechos con dimensiones conformadas.** Los tres comparten `dim_estacion`,
`dim_fecha` y `dim_franja`. Por eso se pueden cruzar: flujo e inventario de la
misma estación en la misma franja se combinan con un join directo por las tres
llaves. Ese cruce es exactamente el que necesita el objetivo de negocio del
PSet #1: `inventario proyectado = inventario actual + flujo predicho`.

**Fecha y hora del día separadas.** `dim_fecha` (un día) y `dim_franja` (96
franjas de 15 min) en vez de una sola dimensión de fecha-hora, que tendría
~35 mil filas por año sin aportar nada.

**`dim_estacion` es SCD tipo 1.** El catálogo GBFS solo existe desde que empezó
la recolección, así que no hay versiones pasadas que preservar para los viajes de
2025. La capacidad que cambia en el tiempo no se pierde: vive como medida en
`fct_disponibilidad.capacidad_en_snapshot`, que es donde Kimball ubica un atributo
de estado que varía con cada medición.

**Role-playing dimension.** `dim_estacion` participa dos veces en `fct_viajes`:
como estación de retiro y como estación de arribo.

**Miembro "desconocido".** `dim_estacion` incluye una fila `DESCONOCIDA` para
viajes sin estación de arribo. Así la llave foránea nunca es nula y el test de
`relationships` valida el 100% de las filas.

**Mini-dimensión de perfil.** Los datos abiertos no traen identificador de
usuario (por privacidad). Lo que sí existe es un perfil demográfico: género ×
rango de edad, 28 combinaciones generadas completas.

**Medidas semi-aditivas.** `bicis_disponibles` se puede promediar en el tiempo,
pero no sumar entre snapshots: sumar el inventario de dos momentos no significa
nada. Está documentado en el modelo para que ningún consumidor lo haga.

## Star schema vs. OBT

| | Star schema (Gold) | OBT |
|---|---|---|
| Para qué | Analizar, auditar, mantener integridad | Entrenar el modelo |
| Forma | Hechos + dimensiones normalizadas | Una tabla ancha, sin joins |
| Consumidor | Analista, dashboard, dbt tests | Script de ML en Python |
| Cambios | Se agrega una dimensión sin tocar hechos | Se reconstruye completa |

En este proyecto **se usa el star schema** para responder preguntas como *¿qué
estaciones tienen más salidas los lunes en hora pico?* o para auditar la calidad
(los tests de integridad referencial viven ahí). **Se usa la OBT** para entrenar y
servir el modelo: una fila por observación, una columna por variable, con los
rezagos y los objetivos ya calculados.

No compiten: la OBT se construye **desde** el star schema. Si mañana se agrega el
clima como dimensión, se agrega a Gold y la OBT se reconstruye.

## Tests de dbt

Los tests validan reglas del negocio y de la física del sistema, no solo nulos:

| Test | Regla que valida |
|---|---|
| `combinacion_unica(estacion_key, fecha_key, franja_key)` | El grain declarado se cumple |
| `flujo_neto = llegadas - salidas` | La medida derivada cuadra exactamente |
| `conservacion_de_viajes` | La agregación a franjas no perdió ni duplicó viajes |
| `combinacion_unica(bici_id, retiro_ts)` | Una bici no inicia dos viajes en el mismo segundo |
| `arribo_ts >= retiro_ts` | Nadie llega antes de salir |
| `duracion_minutos >= 1` | La limpieza eliminó los falsos arranques |
| `capacidad_cuadra_con_catalogo` (warn) | Bicis + anclajes (disponibles y deshabilitados) = capacidad |
| `relationships` en todas las FK | Ningún hecho apunta a una dimensión inexistente |
| `ocupacion_pct between 0 and 1` | La ocupación es una proporción válida |
