"""Construye la One Big Table (OBT) a partir de la capa Gold con Spark.

GRAIN DE LA OBT: una estacion x un dia x una franja de 15 minutos.
Es el mismo grain de fct_flujo_estacion, el hecho central. Todo lo demas se
le agrega como columnas: atributos de las dimensiones, disponibilidad
agregada a la franja, rezagos (lags) y los objetivos de prediccion.

POR QUE LA OBT: el modelo de ciencia de datos necesita UNA tabla plana con
una fila por observacion y una columna por variable. El star schema es la
estructura correcta para analizar y para mantener la integridad; la OBT es
la estructura correcta para entrenar. No compiten: la OBT se construye desde
el star schema.

VALIDACION DE JOINS: todos los joins son LEFT desde el hecho central contra
dimensiones cuya llave es unica. Si alguna dimension tuviera la llave
repetida, el join multiplicaria filas. El job lo verifica ANTES y DESPUES de
unir, y aborta sin escribir si algo no cuadra.

Uso (desde el contenedor de Spark):
    sh /opt/proyecto/spark/submit_obt.sh
"""
import os
import sys
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

FUENTE = "net.snowflake.spark.snowflake"
TABLA_DESTINO = "OBT_ESTACION_VENTANA"


def opciones_snowflake(schema: str) -> dict:
    cuenta = os.environ["SNOWFLAKE_ACCOUNT"]
    return {
        "sfURL": f"{cuenta}.snowflakecomputing.com",
        "sfUser": os.environ["SNOWFLAKE_USER"],
        "sfPassword": os.environ["SNOWFLAKE_PASSWORD"],
        "sfRole": os.environ.get("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        "sfWarehouse": os.environ.get("SNOWFLAKE_WAREHOUSE", "WH_PSET2"),
        "sfDatabase": os.environ.get("SNOWFLAKE_DATABASE", "ECOBICI"),
        "sfSchema": schema,
    }


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def leer(spark, tabla: str):
    df = (
        spark.read.format(FUENTE)
        .options(**opciones_snowflake("GOLD"))
        .option("dbtable", tabla)
        .load()
    )
    # Snowflake devuelve los nombres en MAYUSCULAS; se normalizan.
    return df.toDF(*[c.lower() for c in df.columns])


def exigir_llave_unica(df, llave: str, nombre: str) -> None:
    """Una dimension con llave repetida multiplicaria filas en el join."""
    total = df.count()
    distintas = df.select(llave).distinct().count()
    estado = "OK" if total == distintas else "FALLA"
    log(f"  [{estado}] {nombre}: {total:,} filas, {distintas:,} llaves distintas")
    if total != distintas:
        raise SystemExit(f"{nombre} tiene la llave '{llave}' duplicada: el join duplicaria filas")


def main() -> int:
    spark = SparkSession.builder.appName("pset2-construir-obt").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    log("leyendo capa Gold desde Snowflake")
    flujo = leer(spark, "FCT_FLUJO_ESTACION")
    estacion = leer(spark, "DIM_ESTACION")
    fecha = leer(spark, "DIM_FECHA")
    franja = leer(spark, "DIM_FRANJA")
    disponibilidad = leer(spark, "FCT_DISPONIBILIDAD")

    # ---------------------------------------------- 1. validacion PREVIA
    log("validacion previa: unicidad de llaves de las dimensiones")
    exigir_llave_unica(estacion, "estacion_key", "dim_estacion")
    exigir_llave_unica(fecha, "fecha_key", "dim_fecha")
    exigir_llave_unica(franja, "franja_key", "dim_franja")

    flujo = flujo.cache()
    filas_hecho = flujo.count()
    salidas_hecho = flujo.agg(F.sum("salidas")).first()[0]
    log(f"hecho central fct_flujo_estacion: {filas_hecho:,} filas, {salidas_hecho:,} salidas")

    # ------------------------- 2. disponibilidad agregada al grain de la OBT
    # fct_disponibilidad tiene un snapshot cada ~2 minutos: ~7 por franja.
    # Se resume a una fila por estacion-franja ANTES de unir; unir el detalle
    # directamente multiplicaria cada fila del hecho por ~7.
    disp_franja = disponibilidad.groupBy("estacion_key", "fecha_key", "franja_key").agg(
        F.round(F.avg("bicis_disponibles"), 2).alias("bicis_promedio"),
        F.min("bicis_disponibles").alias("bicis_minimo"),
        F.round(F.avg("anclajes_disponibles"), 2).alias("anclajes_promedio"),
        F.round(F.avg("ocupacion_pct"), 4).alias("ocupacion_promedio"),
        F.round(F.avg(F.col("esta_vacia").cast("int")), 4).alias("pct_tiempo_vacia"),
        F.round(F.avg(F.col("esta_llena").cast("int")), 4).alias("pct_tiempo_llena"),
        F.max(F.col("es_critica").cast("int")).alias("tuvo_estado_critico"),
        F.max("capacidad_en_snapshot").alias("capacidad_en_snapshot"),
        F.count("*").alias("n_snapshots"),
    )

    # Inventario al CIERRE de la franja: el ultimo snapshot. Es el "inventario
    # actual" de la formula del PSet #1 (inventario proyectado = inventario
    # actual + flujo predicho). El promedio o el minimo no sirven para eso.
    ultimo = Window.partitionBy("estacion_key", "fecha_key", "franja_key").orderBy(
        F.col("snapshot_ts").desc()
    )
    cierre = (
        disponibilidad
        .withColumn("n", F.row_number().over(ultimo))
        .filter(F.col("n") == 1)
        .select(
            "estacion_key", "fecha_key", "franja_key",
            F.col("bicis_disponibles").alias("bicis_al_cierre"),
            F.col("anclajes_disponibles").alias("anclajes_al_cierre"),
        )
    )
    disp_franja = disp_franja.join(cierre, ["estacion_key", "fecha_key", "franja_key"], "left")

    # ------------------------------------------------------------ 3. joins
    obt = (
        flujo
        .join(
            F.broadcast(estacion.select(
                "estacion_key", "estacion_codigo", "nombre", "latitud", "longitud",
                "capacidad_actual", "tamano", "es_estacion_doble", "en_catalogo_actual",
            )),
            "estacion_key", "left",
        )
        .join(
            F.broadcast(fecha.select(
                "fecha_key", "fecha", "anio", "mes", "dia_semana", "nombre_dia",
                "es_fin_de_semana", "es_feriado", "es_dia_laboral",
            )),
            "fecha_key", "left",
        )
        .join(
            F.broadcast(franja.select(
                "franja_key", "hora", "etiqueta", "periodo_del_dia", "es_hora_pico",
            )),
            "franja_key", "left",
        )
        .join(disp_franja, ["estacion_key", "fecha_key", "franja_key"], "left")
    )

    # ------------------------------------------------ 4. rezagos y objetivos
    # La grilla es densa (una fila por franja aunque no haya actividad), por
    # eso desplazar N filas equivale exactamente a desplazar N x 15 minutos.
    # Con una tabla dispersa, lag(1) apuntaria a "la ultima franja con
    # actividad", que puede ser de hace horas: un error silencioso.
    orden = Window.partitionBy("estacion_key").orderBy("fecha_key", "franja_key")

    obt = (
        obt
        # Pasado: lo que el modelo puede usar como entrada.
        .withColumn("salidas_lag_15m", F.lag("salidas", 1).over(orden))
        .withColumn("llegadas_lag_15m", F.lag("llegadas", 1).over(orden))
        .withColumn("salidas_ultima_hora", F.sum("salidas").over(orden.rowsBetween(-4, -1)))
        .withColumn("llegadas_ultima_hora", F.sum("llegadas").over(orden.rowsBetween(-4, -1)))
        .withColumn("salidas_mismo_momento_ayer", F.lag("salidas", 96).over(orden))
        .withColumn("salidas_mismo_momento_semana_pasada", F.lag("salidas", 96 * 7).over(orden))
        .withColumn("llegadas_mismo_momento_semana_pasada", F.lag("llegadas", 96 * 7).over(orden))
        # Futuro: lo que el modelo debe predecir (horizontes del PSet #1).
        .withColumn("y_salidas_prox_30m", F.sum("salidas").over(orden.rowsBetween(1, 2)))
        .withColumn("y_llegadas_prox_30m", F.sum("llegadas").over(orden.rowsBetween(1, 2)))
        .withColumn("y_salidas_prox_60m", F.sum("salidas").over(orden.rowsBetween(1, 4)))
        .withColumn("y_llegadas_prox_60m", F.sum("llegadas").over(orden.rowsBetween(1, 4)))
        .withColumn(
            "y_flujo_neto_prox_60m",
            F.col("y_llegadas_prox_60m") - F.col("y_salidas_prox_60m"),
        )
        # Objetivo de NEGOCIO: la estacion entra en estado critico (0 bicis o
        # 0 anclajes, en servicio) en alguna de las franjas siguientes.
        .withColumn("y_critica_prox_30m", F.max("tuvo_estado_critico").over(orden.rowsBetween(1, 2)))
        .withColumn("y_critica_prox_60m", F.max("tuvo_estado_critico").over(orden.rowsBetween(1, 4)))
        # Censura: si la estacion estuvo vacia, las salidas observadas son
        # menores que la demanda real; si estuvo llena, las llegadas.
        .withColumn("salidas_censuradas", F.col("pct_tiempo_vacia") > 0)
        .withColumn("llegadas_censuradas", F.col("pct_tiempo_llena") > 0)
        .withColumn("construido_en", F.current_timestamp())
    )

    obt = obt.cache()

    # ---------------------------------------------- 5. validacion POSTERIOR
    log("validacion posterior de los joins")
    filas_obt = obt.count()
    grain_distinto = obt.select("estacion_key", "fecha_key", "franja_key").distinct().count()
    salidas_obt = obt.agg(F.sum("salidas")).first()[0]
    llaves_nulas = obt.filter(
        F.col("estacion_codigo").isNull() | F.col("fecha").isNull() | F.col("hora").isNull()
    ).count()
    con_disponibilidad = obt.filter(F.col("n_snapshots").isNotNull()).count()

    chequeos = [
        ("filas OBT = filas del hecho central", filas_obt == filas_hecho,
         f"{filas_obt:,} vs {filas_hecho:,}"),
        ("grain unico (estacion, fecha, franja)", grain_distinto == filas_obt,
         f"{grain_distinto:,} combinaciones distintas en {filas_obt:,} filas"),
        ("suma de salidas intacta tras los joins", salidas_obt == salidas_hecho,
         f"{salidas_obt:,} vs {salidas_hecho:,}"),
        ("todas las filas encontraron sus dimensiones", llaves_nulas == 0,
         f"{llaves_nulas:,} filas sin dimension"),
    ]
    for nombre, ok, detalle in chequeos:
        log(f"  [{'OK' if ok else 'FALLA'}] {nombre}: {detalle}")

    log(f"  [INFO] filas con disponibilidad GBFS: {con_disponibilidad:,} "
        f"({100 * con_disponibilidad / max(filas_obt, 1):.2f}%)")

    if not all(ok for _, ok, _ in chequeos):
        log("ABORTADO: la OBT no se escribe porque la validacion fallo")
        return 1

    # ------------------------------------------------------ 6. escritura
    log(f"escribiendo OBT.{TABLA_DESTINO} en Snowflake")
    (
        obt.write.format(FUENTE)
        .options(**opciones_snowflake("OBT"))
        .option("dbtable", TABLA_DESTINO)
        .mode("overwrite")
        .save()
    )

    # La evidencia de la validacion queda en Snowflake junto a la OBT.
    evidencia = spark.createDataFrame(
        [(n, bool(ok), d) for n, ok, d in chequeos],
        "chequeo string, aprobado boolean, detalle string",
    ).withColumn("ejecutado_en", F.current_timestamp())
    (
        evidencia.write.format(FUENTE)
        .options(**opciones_snowflake("OBT"))
        .option("dbtable", "VALIDACION_OBT")
        .mode("overwrite")
        .save()
    )

    log(f"OK: OBT.{TABLA_DESTINO} escrita con {filas_obt:,} filas y {len(obt.columns)} columnas")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
