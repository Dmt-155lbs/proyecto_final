"""Ingesta de viajes historicos de Ecobici a la capa Bronze de Snowflake.

Contrato de la capa Bronze: se conserva el dato EXACTAMENTE como vino.
Todas las columnas se cargan como VARCHAR y no se aplica ninguna limpieza,
cast ni filtro. Lo unico que se agrega son tres columnas de metadatos de
ingesta (_PERIODO, _ARCHIVO_ORIGEN, _INGESTADO_EN) para poder rastrear el
origen de cada fila y reprocesar sin volver a descargar.

Estrategia de carga: descarga -> PUT a un stage interno -> COPY INTO.
Es el patron nativo de Snowflake y evita mandar 95 MB fila por fila.

Idempotencia: antes de cada COPY se borran las filas del mismo periodo.
Eso permite re-ejecutar un backfill N veces sin duplicar datos, que es
exactamente lo que un backfill necesita para ser seguro.

Uso:
    python ingesta_viajes.py --periodo 2026-08
    python ingesta_viajes.py --periodo 2026-08 --muestra 50000   # desarrollo
"""
import argparse
import csv
import os
import sys
from pathlib import Path

import requests

from catalogo_ecobici import cargar
from sf import conectar, log, normalizar

TMP = Path(os.environ.get("DIR_TMP", "/app/data/tmp"))

# Orden canonico de la tabla Bronze. El CSV de Ecobici cambia de nombre de
# columna entre meses, asi que el mapeo se resuelve leyendo la cabecera real
# de cada archivo en vez de asumir un orden fijo.
CANONICAS = [
    "genero_usuario",
    "edad_usuario",
    "bici",
    "ciclo_estacion_retiro",
    "fecha_retiro",
    "hora_retiro",
    "ciclo_estacion_arribo",
    "fecha_arribo",
    "hora_arribo",
]

# Variantes reales encontradas en los archivos publicados.
ALIAS = {
    "ciclo_estacionarribo": "ciclo_estacion_arribo",
    "ciclo_estacion_arribo": "ciclo_estacion_arribo",
    "ciclo_estacionretiro": "ciclo_estacion_retiro",
    "genero_usuario": "genero_usuario",
    "edad_usuario": "edad_usuario",
}

DDL = """
CREATE TABLE IF NOT EXISTS BRONZE.RAW_VIAJES (
    GENERO_USUARIO         VARCHAR,
    EDAD_USUARIO           VARCHAR,
    BICI                   VARCHAR,
    CICLO_ESTACION_RETIRO  VARCHAR,
    FECHA_RETIRO           VARCHAR,
    HORA_RETIRO            VARCHAR,
    CICLO_ESTACION_ARRIBO  VARCHAR,
    FECHA_ARRIBO           VARCHAR,
    HORA_ARRIBO            VARCHAR,
    _PERIODO               VARCHAR,
    _ARCHIVO_ORIGEN        VARCHAR,
    _INGESTADO_EN          TIMESTAMP_NTZ
)
COMMENT = 'Bronze: viajes de Ecobici sin transformar. Todo VARCHAR a proposito.'
"""


def descargar(url: str, destino: Path, muestra: int | None) -> None:
    log(f"descargando {url.rsplit('/', 1)[-1]}")
    r = requests.get(url, stream=True, timeout=300, headers={"User-Agent": "Mozilla/5.0"})
    r.raise_for_status()
    destino.parent.mkdir(parents=True, exist_ok=True)

    if muestra is None:
        bytes_escritos = 0
        with open(destino, "wb") as f:
            for chunk in r.iter_content(1 << 20):
                f.write(chunk)
                bytes_escritos += len(chunk)
        log(f"descargado: {bytes_escritos / 1e6:.1f} MB")
    else:
        # Modo desarrollo: corta a N filas para no gastar tiempo ni creditos.
        escritas = 0
        with open(destino, "w", encoding="utf-8", newline="") as f:
            for linea in r.iter_lines(decode_unicode=True):
                f.write(linea + "\n")
                escritas += 1
                if escritas > muestra:
                    break
        r.close()
        log(f"descargado (muestra): {escritas - 1} filas")


def leer_cabecera(archivo: Path) -> list[str]:
    with open(archivo, "r", encoding="utf-8", errors="replace", newline="") as f:
        fila = next(csv.reader(f))
    return [normalizar(c) for c in fila]


def mapear_posiciones(cabecera: list[str]) -> list[str]:
    """Devuelve la expresion $n de cada columna canonica segun la cabecera real.

    Si una columna canonica no existe en este archivo, se carga como NULL en
    vez de fallar: preferimos ingerir el mes y documentar el hueco antes que
    perder el periodo completo.
    """
    indice: dict[str, int] = {}
    for i, col in enumerate(cabecera, start=1):
        indice[ALIAS.get(col, col)] = i

    exprs, faltantes = [], []
    for c in CANONICAS:
        if c in indice:
            exprs.append(f"${indice[c]}")
        else:
            exprs.append("NULL")
            faltantes.append(c)

    if faltantes:
        log(f"AVISO deriva de esquema: faltan {faltantes} -> se cargan como NULL")
    if len(cabecera) != len(CANONICAS):
        log(f"AVISO el archivo trae {len(cabecera)} columnas, esperabamos {len(CANONICAS)}")
    return exprs


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--periodo", required=True, help="YYYY-MM")
    ap.add_argument("--muestra", type=int, default=None, help="cargar solo N filas")
    args = ap.parse_args()

    catalogo = cargar()
    if args.periodo not in catalogo:
        log(f"ERROR: el periodo {args.periodo} no existe en el catalogo de Ecobici")
        log(f"disponibles: {min(catalogo)} .. {max(catalogo)}")
        return 2

    url = catalogo[args.periodo]
    archivo = TMP / f"viajes_{args.periodo}.csv"
    descargar(url, archivo, args.muestra)

    cabecera = leer_cabecera(archivo)
    log(f"cabecera detectada: {cabecera}")
    exprs = mapear_posiciones(cabecera)

    cn = conectar("BRONZE")
    cur = cn.cursor()
    try:
        cur.execute(DDL)
        cur.execute("CREATE STAGE IF NOT EXISTS BRONZE.STG_VIAJES")

        ruta_stage = f"@BRONZE.STG_VIAJES/periodo={args.periodo}"
        cur.execute(f"REMOVE {ruta_stage}")

        log("subiendo al stage interno (PUT, con compresion automatica)")
        ruta_put = archivo.as_posix().replace("\\", "/")
        cur.execute(
            f"PUT 'file://{ruta_put}' '{ruta_stage}' "
            f"AUTO_COMPRESS=TRUE OVERWRITE=TRUE PARALLEL=4"
        )

        # Idempotencia: el backfill puede re-ejecutarse sin duplicar.
        cur.execute("DELETE FROM BRONZE.RAW_VIAJES WHERE _PERIODO = %s", (args.periodo,))
        borradas = cur.rowcount or 0
        if borradas:
            log(f"idempotencia: {borradas:,} filas previas del periodo eliminadas")

        seleccion = ", ".join(exprs)
        cur.execute(f"""
            COPY INTO BRONZE.RAW_VIAJES
            FROM (
                SELECT {seleccion},
                       '{args.periodo}',
                       METADATA$FILENAME,
                       CURRENT_TIMESTAMP()
                FROM {ruta_stage}
            )
            FILE_FORMAT = (
                TYPE = CSV
                SKIP_HEADER = 1
                FIELD_OPTIONALLY_ENCLOSED_BY = '"'
                EMPTY_FIELD_AS_NULL = FALSE
            )
            ON_ERROR = 'CONTINUE'
        """)
        for fila in cur.fetchall():
            log(f"COPY -> {fila}")

        cur.execute(
            "SELECT COUNT(*) FROM BRONZE.RAW_VIAJES WHERE _PERIODO = %s", (args.periodo,)
        )
        total = cur.fetchone()[0]
        log(f"OK periodo {args.periodo}: {total:,} filas en BRONZE.RAW_VIAJES")
    finally:
        cur.close()
        cn.close()
        archivo.unlink(missing_ok=True)

    return 0


if __name__ == "__main__":
    sys.exit(main())
