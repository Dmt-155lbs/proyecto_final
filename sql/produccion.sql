-- Objetos de produccion del PSet #4 (simulacion, predicciones, monitoreo).
-- Idempotente: se puede correr N veces. Lo ejecuta scripts/produccion/preparar_lotes.py.

CREATE SCHEMA IF NOT EXISTS ECOBICI.PRODUCCION;
USE SCHEMA ECOBICI.PRODUCCION;

-- Definicion de los lotes de la simulacion (src/lotes.py)
CREATE TABLE IF NOT EXISTS LOTES (
    LOTE_ID          VARCHAR,
    INICIO           DATE,
    FIN              DATE,
    DERIVA_INDUCIDA  BOOLEAN,
    DESCRIPCION      VARCHAR
);

-- Entradas de cada lote (lo que la API recibe). Las filas de L07-L10 estan
-- alteradas segun src/lotes.py::inducir_deriva (columna DERIVA_INDUCIDA).
-- LOTES_ENTRADA y LOTES_TARGET se crean con write_pandas (overwrite) desde la OBT.

-- Cada prediccion servida por la API (trazabilidad: version y run_id)
CREATE TABLE IF NOT EXISTS PREDICCIONES (
    ID_PREDICCION    VARCHAR,
    TS_PREDICCION    TIMESTAMP_NTZ,
    LOTE_ID          VARCHAR,
    ESTACION_CODIGO  VARCHAR,
    FECHA            DATE,
    FRANJA_KEY       NUMBER,
    ENTRADAS         VARCHAR,        -- JSON de la fila de entrada (incluye bicis_disponibles)
    PREDICCION       FLOAT,
    DECISION         VARCHAR,
    BICIS_A_REPONER  NUMBER,
    MODELO_NOMBRE    VARCHAR,
    MODELO_VERSION   VARCHAR,
    MODELO_ALIAS     VARCHAR,
    RUN_ID           VARCHAR,
    RESPALDO         BOOLEAN,
    LATENCIA_MS      FLOAT,          -- latencia de la solicitud que produjo la prediccion
    N_SOLICITUD      NUMBER          -- filas de esa solicitud (1 = /predecir)
);

-- Cada solicitud HTTP (incluye 4xx y 5xx): metricas de sistema
CREATE TABLE IF NOT EXISTS SOLICITUDES (
    TS           TIMESTAMP_NTZ,
    ENDPOINT     VARCHAR,
    METODO       VARCHAR,
    CODIGO       NUMBER,
    LATENCIA_MS  FLOAT,
    LOTE_ID      VARCHAR
);

-- Metricas por lote en formato largo (una fila por metrica)
CREATE TABLE IF NOT EXISTS MONITOREO (
    LOTE_ID      VARCHAR,
    TS_CALCULO   TIMESTAMP_NTZ,
    TIPO         VARCHAR,     -- sistema | modelo | datos | deriva | negocio | subgrupo
    METRICA      VARCHAR,
    FEATURE      VARCHAR,
    VALOR        FLOAT,
    DETALLE      VARCHAR
);

CREATE TABLE IF NOT EXISTS ALERTAS (
    LOTE_ID                  VARCHAR,
    TS_ALERTA                TIMESTAMP_NTZ,
    ALERTA_ID                VARCHAR,
    METRICA                  VARCHAR,
    FEATURE                  VARCHAR,
    VALOR                    FLOAT,
    UMBRAL                   VARCHAR,
    VENTANA                  VARCHAR,
    SEVERIDAD                VARCHAR,
    DESTINATARIO             VARCHAR,
    ACCION                   VARCHAR,
    DISPARA_REENTRENAMIENTO  BOOLEAN
);

-- Una fila por reentrenamiento (tambien queda en MLflow con tag fase=reentrenamiento)
CREATE TABLE IF NOT EXISTS REENTRENAMIENTOS (
    TS                    TIMESTAMP_NTZ,
    LOTE_DISPARO          VARCHAR,
    MOTIVO                VARCHAR,
    RUN_ID                VARCHAR,
    VERSION_CHALLENGER    VARCHAR,
    VERSION_CHAMPION      VARCHAR,
    LOTE_EVALUACION       VARCHAR,
    COSTO_CHAMPION        FLOAT,
    COSTO_CHALLENGER      FLOAT,
    MAE_CHAMPION          FLOAT,
    MAE_CHALLENGER        FLOAT,
    REGLA_RECOMIENDA      BOOLEAN,
    DECISION              VARCHAR,   -- promovido | rechazado_por_regla | rechazado_por_persona | pendiente
    COMENTARIO            VARCHAR
);
