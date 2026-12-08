"""Helper compartido: conexion a Snowflake y utilidades de log.

Las credenciales SIEMPRE se leen de variables de entorno (nunca hardcodeadas
ni impresas). Kestra las inyecta desde el .env via docker-compose.
"""
import os
import sys
import time

import snowflake.connector


def log(msg: str) -> None:
    """Log con timestamp, a stdout, para que Kestra lo capture."""
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}", flush=True)


def conectar(schema: str | None = None):
    """Abre conexion a Snowflake usando las variables de entorno.

    Falla rapido y con mensaje claro si falta alguna credencial: es preferible
    un error explicito a un timeout de red confuso.
    """
    requeridas = ["SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"]
    faltantes = [v for v in requeridas if not os.environ.get(v)]
    if faltantes:
        log(f"ERROR: faltan variables de entorno: {', '.join(faltantes)}")
        sys.exit(2)

    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.environ.get("SNOWFLAKE_ROLE"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "ECOBICI"),
        schema=schema or os.environ.get("SNOWFLAKE_SCHEMA", "BRONZE"),
        login_timeout=60,
        network_timeout=300,
    )


def normalizar(nombre: str) -> str:
    """Normaliza un nombre de columna del CSV a snake_case sin acentos.

    El CSV de Ecobici trae inconsistencias reales entre meses
    (p.ej. 'Ciclo_Estacion_Retiro' pero 'Ciclo_EstacionArribo', sin guion bajo).
    """
    tabla = str.maketrans("áéíóúüñÁÉÍÓÚÜÑ", "aeiouunAEIOUUN")
    s = nombre.strip().translate(tabla).lower()
    s = "".join(c if c.isalnum() else "_" for c in s)
    while "__" in s:
        s = s.replace("__", "_")
    return s.strip("_")
