"""Ingesta del feed GBFS de Ecobici (disponibilidad en tiempo real) a Bronze.

CONTEXTO DE NEGOCIO
El feed GBFS reporta el estado ACTUAL de cada cicloestacion y se sobrescribe:
no existe historico publicado. Cada minuto que no se muestrea es un minuto
que se pierde para siempre. Por eso este colector arranca desde el dia 1,
aunque el modelo todavia no lo consuma.

DECISION DE ARQUITECTURA (y de costo)
Snowflake factura un MINIMO DE 60 SEGUNDOS cada vez que el warehouse se
reanuda. Un INSERT cada 2 minutos serian ~720 reanudaciones diarias, es decir
~12 creditos/dia solo en arranques: el trial se agotaria en dos semanas.

En cambio, PUT hacia un stage interno NO consume warehouse (es transferencia
de archivo, no computo). Por eso el pipeline se parte en dos:

    modo snapshot  (cada 2 min)  -> fetch + PUT al stage. Costo de computo: 0
    modo copy      (cada hora)   -> COPY INTO. 24 reanudaciones/dia en vez de 720

CONTRATO BRONZE
Se guarda la respuesta COMPLETA del feed como VARIANT, una fila por llamada
a la API. No se aplana aqui: eso ocurre en Silver con LATERAL FLATTEN. Asi
Bronze conserva el dato exactamente como lo entrego la fuente.

Uso:
    python ingesta_gbfs.py --modo snapshot
    python ingesta_gbfs.py --modo copy
"""
import argparse
import gzip
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

from sf import conectar, log

FEEDS = {
    "status": "https://gbfs.mex.lyftbikes.com/gbfs/es/station_status.json",
    "information": "https://gbfs.mex.lyftbikes.com/gbfs/es/station_information.json",
}
TMP = Path(os.environ.get("DIR_TMP", "/app/data/tmp"))

DDL = """
CREATE TABLE IF NOT EXISTS BRONZE.RAW_GBFS (
    FEED           VARCHAR,
    SNAPSHOT_TS    TIMESTAMP_NTZ,
    LAST_UPDATED   NUMBER,
    TTL            NUMBER,
    N_ESTACIONES   NUMBER,
    PAYLOAD        VARIANT,
    _ARCHIVO_ORIGEN VARCHAR,
    _INGESTADO_EN  TIMESTAMP_NTZ
)
COMMENT = 'Bronze: respuesta cruda del feed GBFS, una fila por llamada a la API.'
"""


def snapshot(feeds: list[str]) -> int:
    """Descarga los feeds y los sube al stage. No usa warehouse."""
    ahora = datetime.now(timezone.utc)
    sello = ahora.strftime("%Y%m%dT%H%M%SZ")
    TMP.mkdir(parents=True, exist_ok=True)

    archivos: list[tuple[str, Path]] = []
    for feed in feeds:
        url = FEEDS[feed]
        try:
            r = requests.get(url, timeout=30, headers={"User-Agent": "Mozilla/5.0"})
            r.raise_for_status()
            datos = r.json()
        except Exception as e:
            # Un snapshot perdido no debe tumbar el flow: el siguiente corre
            # en 2 minutos. Se reporta y se sigue.
            log(f"ERROR al consultar feed '{feed}': {type(e).__name__}: {e}")
            continue

        estaciones = datos.get("data", {}).get("stations", [])
        fila = {
            "FEED": feed,
            "SNAPSHOT_TS": ahora.strftime("%Y-%m-%d %H:%M:%S"),
            "LAST_UPDATED": datos.get("last_updated"),
            "TTL": datos.get("ttl"),
            "N_ESTACIONES": len(estaciones),
            "PAYLOAD": datos,
        }

        # NDJSON comprimido: es el formato que COPY INTO lee de forma nativa.
        destino = TMP / f"gbfs_{feed}_{sello}.json.gz"
        with gzip.open(destino, "wt", encoding="utf-8") as f:
            f.write(json.dumps(fila, ensure_ascii=False))
        archivos.append((feed, destino))
        log(f"feed '{feed}': {len(estaciones)} estaciones, ttl={datos.get('ttl')}s")

    if not archivos:
        log("ERROR: ningun feed respondio")
        return 1

    cn = conectar("BRONZE")
    cur = cn.cursor()
    try:
        # CREATE STAGE es metadata: tampoco reanuda el warehouse.
        cur.execute("CREATE STAGE IF NOT EXISTS BRONZE.STG_GBFS")
        for feed, ruta in archivos:
            particion = ahora.strftime(f"feed={feed}/fecha=%Y-%m-%d/hora=%H")
            cur.execute(
                f"PUT 'file://{ruta.as_posix()}' '@BRONZE.STG_GBFS/{particion}' "
                f"AUTO_COMPRESS=FALSE OVERWRITE=TRUE"
            )
            log(f"PUT -> @BRONZE.STG_GBFS/{particion}/{ruta.name}")
            ruta.unlink(missing_ok=True)
    finally:
        cur.close()
        cn.close()
    return 0


def copiar() -> int:
    """Carga a la tabla lo acumulado en el stage y limpia lo ya cargado."""
    cn = conectar("BRONZE")
    cur = cn.cursor()
    try:
        cur.execute(DDL)
        t0 = time.time()
        cur.execute("""
            COPY INTO BRONZE.RAW_GBFS
            FROM (
                SELECT $1:FEED::VARCHAR,
                       $1:SNAPSHOT_TS::TIMESTAMP_NTZ,
                       $1:LAST_UPDATED::NUMBER,
                       $1:TTL::NUMBER,
                       $1:N_ESTACIONES::NUMBER,
                       $1:PAYLOAD,
                       METADATA$FILENAME,
                       CURRENT_TIMESTAMP()
                FROM @BRONZE.STG_GBFS
            )
            FILE_FORMAT = (TYPE = JSON)
            ON_ERROR = 'CONTINUE'
            PURGE = TRUE
        """)
        filas = cur.fetchall()
        cargados = sum(1 for _ in filas)
        log(f"COPY: {cargados} archivo(s) procesado(s) en {time.time() - t0:.1f}s")
        for f in filas[:5]:
            log(f"  {f}")

        cur.execute("""
            SELECT COUNT(*), MIN(SNAPSHOT_TS), MAX(SNAPSHOT_TS)
            FROM BRONZE.RAW_GBFS WHERE FEED = 'status'
        """)
        n, desde, hasta = cur.fetchone()
        log(f"acumulado en BRONZE.RAW_GBFS (status): {n:,} snapshots | {desde} .. {hasta}")
    finally:
        cur.close()
        cn.close()
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--modo", choices=["snapshot", "copy"], required=True)
    ap.add_argument(
        "--feeds",
        default="status",
        help="lista separada por comas: status,information. "
             "'information' cambia poco: basta una vez al dia.",
    )
    args = ap.parse_args()

    if args.modo == "snapshot":
        feeds = [f.strip() for f in args.feeds.split(",") if f.strip() in FEEDS]
        return snapshot(feeds)
    return copiar()


if __name__ == "__main__":
    sys.exit(main())
