"""Registro de predicciones y solicitudes (trazabilidad y metricas de sistema).

Cada prediccion queda con su id, timestamp, entradas, salida, decision,
version del modelo, run_id y latencia. Cada solicitud HTTP (incluidas las
rechazadas con 4xx y las fallidas con 5xx) queda con su endpoint, codigo y
latencia: de ahi salen p50/p95, tasa de errores, volumen y disponibilidad.

Destino (REGISTRO_DESTINO):
    snowflake  -> ECOBICI.PRODUCCION.PREDICCIONES y .SOLICITUDES (write_pandas)
    archivo    -> CSV en REGISTRO_DIR (desarrollo local)
    ninguno    -> solo memoria (pruebas / CI, sin credenciales)

La escritura es asincrona: un hilo vacia la cola cada REGISTRO_INTERVALO_S
segundos, asi la latencia de la prediccion no incluye la de Snowflake. Si
Snowflake falla, las filas se reintentan en el siguiente ciclo (no se pierden
mientras el proceso viva) y el error se reporta en /metricas.
"""
from __future__ import annotations

import logging
import os
import queue
import threading
import time
from collections import deque
from pathlib import Path

import numpy as np
import pandas as pd

log = logging.getLogger("api.registro")

DESTINO = os.environ.get("REGISTRO_DESTINO", "ninguno")
INTERVALO_S = float(os.environ.get("REGISTRO_INTERVALO_S", "5"))
DIR = Path(os.environ.get("REGISTRO_DIR", "registro_local"))
ESQUEMA = os.environ.get("SNOWFLAKE_SCHEMA_PRODUCCION", "PRODUCCION")


class Registro:
    def __init__(self, destino: str = DESTINO, ventana: int = 2000):
        self.destino = destino
        self._colas = {"PREDICCIONES": queue.Queue(), "SOLICITUDES": queue.Queue()}
        self._pendientes: dict[str, list[pd.DataFrame]] = {"PREDICCIONES": [], "SOLICITUDES": []}
        # ventana en memoria para /metricas (no depende del destino)
        self.solicitudes = deque(maxlen=ventana)
        self.inicio = time.time()
        self.ultimo_error: str | None = None
        self.filas_escritas = {"PREDICCIONES": 0, "SOLICITUDES": 0}
        self._parar = threading.Event()
        self._hilo = None

    # ----------------------------------------------------------- entrada
    def prediccion(self, df: pd.DataFrame) -> None:
        if self.destino != "ninguno" and len(df):
            self._colas["PREDICCIONES"].put(df)

    def solicitud(self, fila: dict) -> None:
        self.solicitudes.append(fila)
        if self.destino != "ninguno":
            self._colas["SOLICITUDES"].put(pd.DataFrame([fila]))

    # ----------------------------------------------------------- escritura
    def iniciar(self) -> None:
        if self.destino == "ninguno":
            return
        self._hilo = threading.Thread(target=self._bucle, daemon=True, name="registro")
        self._hilo.start()

    def detener(self) -> None:
        self._parar.set()
        if self._hilo:
            self._hilo.join(timeout=30)
        self.vaciar()

    def _bucle(self) -> None:
        while not self._parar.wait(INTERVALO_S):
            self.vaciar()

    def vaciar(self) -> None:
        for tabla, cola in self._colas.items():
            while True:
                try:
                    self._pendientes[tabla].append(cola.get_nowait())
                except queue.Empty:
                    break
            if not self._pendientes[tabla]:
                continue
            df = pd.concat(self._pendientes[tabla], ignore_index=True)
            try:
                self._escribir(tabla, df)
                self._pendientes[tabla] = []
                self.filas_escritas[tabla] += len(df)
                self.ultimo_error = None
            except Exception as e:  # se reintenta en el siguiente ciclo
                self.ultimo_error = f"{tabla}: {type(e).__name__}: {e}"[:300]
                self._pendientes[tabla] = [df]
                log.error("no se pudo registrar en %s: %s", tabla, e)

    def _escribir(self, tabla: str, df: pd.DataFrame) -> None:
        if self.destino == "archivo":
            DIR.mkdir(parents=True, exist_ok=True)
            ruta = DIR / f"{tabla.lower()}.csv"
            df.to_csv(ruta, mode="a", header=not ruta.exists(), index=False)
            return
        if self.destino == "snowflake":
            from snowflake.connector.pandas_tools import write_pandas
            cn = _conexion()
            try:
                d = df.copy()
                d.columns = [c.upper() for c in d.columns]
                write_pandas(cn, d, tabla, schema=ESQUEMA, quote_identifiers=False,
                             use_logical_type=True)
            finally:
                cn.close()

    # ----------------------------------------------------------- metricas
    def metricas(self) -> dict:
        s = list(self.solicitudes)
        lat = np.array([x["latencia_ms"] for x in s if x["endpoint"].startswith("/predecir")])
        cod = np.array([x["codigo"] for x in s])
        n = len(s)
        return {
            "solicitudes_en_ventana": n,
            "latencia_p50_ms": float(np.percentile(lat, 50)) if len(lat) else None,
            "latencia_p95_ms": float(np.percentile(lat, 95)) if len(lat) else None,
            "tasa_4xx": float(np.mean((cod >= 400) & (cod < 500))) if n else 0.0,
            "tasa_5xx": float(np.mean(cod >= 500)) if n else 0.0,
            "disponibilidad": float(np.mean(cod < 500)) if n else 1.0,
            "segundos_activo": round(time.time() - self.inicio, 1),
            "filas_registradas": dict(self.filas_escritas),
            "filas_pendientes": {t: sum(len(d) for d in p) + self._colas[t].qsize()
                                 for t, p in self._pendientes.items()},
            "ultimo_error_registro": self.ultimo_error,
            "destino": self.destino,
        }


def _conexion():
    import snowflake.connector
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"], user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"], role=os.environ.get("SNOWFLAKE_ROLE"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "ECOBICI"), schema=ESQUEMA,
        login_timeout=60, network_timeout=300)
