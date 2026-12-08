# Arquitectura

## Diagrama

```mermaid
flowchart LR
    subgraph FUENTES["Fuentes"]
        CSV["CSV mensuales de viajes<br/>ecobici.cdmx.gob.mx<br/>~95 MB por mes"]
        GBFS["Feed GBFS en vivo<br/>station_status.json<br/>station_information.json"]
    end

    subgraph LOCAL["Docker Compose (local)"]
        direction TB
        subgraph KESTRA["Kestra — ingesta y orquestación"]
            F1["gbfs_snapshot<br/>cada 2 min"]
            F2["gbfs_copy<br/>cada hora"]
            F3["viajes_mensual<br/>día 10 · backfill"]
            F5["transformacion<br/>diario + tras carga"]
        end
        DBT["dbt Core<br/>Silver · Gold · tests"]
        SPARK["Spark 3.5<br/>master + worker"]
        PG[("Postgres<br/>metadatos de Kestra")]
    end

    subgraph SF["Snowflake — ECOBICI"]
        direction TB
        STG[/"Stages internos<br/>STG_VIAJES · STG_GBFS"/]
        BR[("BRONZE<br/>RAW_VIAJES · RAW_GBFS")]
        SI[("SILVER<br/>stg_* · int_* · rpt_*")]
        GO[("GOLD<br/>dim_* · fct_*")]
        OBT[("OBT<br/>OBT_ESTACION_VENTANA")]
    end

    CSV --> F3
    GBFS --> F1
    GBFS --> F2
    F1 -- "PUT (sin warehouse)" --> STG
    F3 -- "PUT" --> STG
    F2 -- "COPY INTO" --> BR
    F3 -- "COPY INTO" --> BR
    STG --> BR
    F5 --> DBT
    F5 --> SPARK
    BR -- "source()" --> DBT
    DBT -- "stg_* · int_*" --> SI
    SI -- "ref() · dbt" --> GO
    GO -- "conector spark-snowflake" --> SPARK
    SPARK --> OBT
    KESTRA -.-> PG
    OBT --> ML(["Modelo de predicción<br/>(PSet #3)"])
```

## Flujo de datos

**1. Ingesta (E + L).** Kestra extrae de dos fuentes con cadencias muy distintas:

- **Viajes históricos.** Ecobici publica un CSV por mes durante el mes siguiente.
  El flow `viajes_mensual` corre el día 10 y carga el mes anterior. El archivo se
  sube con `PUT` a un stage interno y se carga con `COPY INTO`: es el patrón
  nativo de Snowflake para archivos grandes, en lugar de insertar ~1,6 millones
  de filas una por una.
- **Disponibilidad en vivo.** El feed GBFS se sobrescribe y no tiene histórico.
  `gbfs_snapshot` guarda una foto cada 2 minutos; `gbfs_copy` la carga cada hora.

**2. Bronze.** Conserva el dato exactamente como vino. Los viajes se cargan con
todas las columnas como `VARCHAR`; el feed GBFS, como la respuesta JSON completa
en una columna `VARIANT`. Solo se agregan metadatos de ingesta (`_PERIODO`,
`_ARCHIVO_ORIGEN`, `_INGESTADO_EN`). Si mañana se descubre un error en la
limpieza, se reprocesa desde Bronze sin volver a descargar.

**3. Silver (dbt).** Dos subcapas, siguiendo la arquitectura vista en clase:

| Subcapa | Modelos | Qué hace |
|---|---|---|
| staging | `stg_*` | Un modelo por tabla cruda. Renombra y tipa. **Cero lógica de negocio.** |
| intermediate | `int_*` | Diagnóstico de calidad, limpieza justificada, unión de fuentes. |

**4. Gold (dbt).** Star schema con tres hechos y cuatro dimensiones conformadas.
Ver [modelo dimensional](modelo_dimensional.md).

**5. OBT (Spark).** Aplana el star schema en una tabla ancha con una fila por
estación × franja de 15 minutos, agrega rezagos y los objetivos de predicción,
valida que los joins no hayan alterado el número de filas, y escribe de vuelta
en Snowflake.

## Decisiones de arquitectura

**Snowflake no está en el `docker-compose.yml`.** Es un servicio en la nube, no
un contenedor. Lo que corre local es la orquestación (Kestra) y el cómputo
distribuido (Spark).

**Dos motores de cómputo, cada uno donde conviene.** dbt no procesa datos: genera
SQL y lo envía a Snowflake, que es quien calcula Silver y Gold. Spark sí procesa
datos él mismo, y se usa para la OBT.

**Cada task de Kestra corre en su propio contenedor** (task runner de Docker). La
imagen `pset2-ingesta` tiene Python y el conector de Snowflake; Kestra no necesita
tener instaladas las dependencias del proyecto.

**La ingesta de GBFS no despierta el warehouse.** Snowflake factura un mínimo de
60 segundos por cada reanudación del warehouse. Insertar cada 2 minutos serían
~720 reanudaciones diarias, unos 12 créditos por día: el trial se agotaría en dos
semanas. `PUT` a un stage interno no usa warehouse; la carga real se hace una vez
por hora. Resultado: 24 reanudaciones al día en vez de 720.

**Compuerta de calidad entre dbt y Spark.** El flow `transformacion` ejecuta
`dbt build`, que corre modelos y tests en orden. Si un test falla, la tarea falla
y Spark no se ejecuta: una OBT construida sobre datos que no pasaron los tests
nunca llega a Snowflake.

**`depends_on` no basta.** Solo garantiza el orden de arranque del contenedor, no
que Postgres ya acepte conexiones. Kestra espera un `healthcheck` de Postgres
(`condition: service_healthy`).

**Versiones fijadas.** Kestra `v1.3.37`, Spark `3.5.3`, Postgres `16-alpine`,
conector `spark-snowflake 3.1.1`. Ninguna imagen usa `latest`.
