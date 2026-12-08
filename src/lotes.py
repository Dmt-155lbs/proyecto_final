"""Lotes de la simulacion de produccion (PSet #4, seccion 5).

Datos posteriores al corte del entrenamiento: noviembre 2026 (viajes publicados
por Ecobici el 3-dic-2026 + snapshots GBFS de todo el mes), cargados por el
pipeline del PSet #2 (Kestra -> dbt -> Spark) a la misma OBT.

10 lotes de 3 dias (el horizonte es 60 min y la decision es cada 15 min; 3
dias dan ~196 000 predicciones por lote y mezclan dias laborales y fines de
semana de forma parecida entre lotes).

DERIVA INDUCIDA (lotes L07 a L10, 19 al 30 de noviembre). Escenario: una
contingencia de movilidad (p. ej. cierre de una linea del Metro) sube 50 % la
demanda de bicis en toda la red desde el 19-nov. Exactamente:
    x' = floor(1.5 * x + 0.5)    (redondeo al entero mas cercano)
  aplicado a  salidas, salidas_lag_15m, salidas_ultima_hora  (dias >= 19-nov)
              y_salidas_prox_60m                              (dias >= 19-nov)
              salidas_mismo_momento_ayer                      (dias >= 20-nov)
              salidas_mismo_momento_semana_pasada             (dias >= 26-nov)
Las dos ultimas respetan el calendario: "ayer" del 19-nov es el 18-nov, que
aun no tenia la contingencia. Las llegadas, el calendario, las estaciones y el
inventario GBFS NO se alteran. Cambia la distribucion de las features de
salidas (deriva de datos) Y el nivel del objetivo (el perfil estacional que el
modelo aprendio ya no describe la demanda): deriva de datos con impacto.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from src.pipeline import columnas_entrada

INICIO_PRODUCCION = "2026-11-01"
FIN_PRODUCCION = "2026-11-30"
INICIO_DERIVA = pd.Timestamp("2026-11-19")
FACTOR_DERIVA = 1.5


@dataclass(frozen=True)
class Lote:
    id: str
    inicio: str
    fin: str

    @property
    def deriva(self) -> bool:
        return pd.Timestamp(self.inicio) >= INICIO_DERIVA


LOTES = [Lote(f"L{i + 1:02d}",
              str((pd.Timestamp(INICIO_PRODUCCION) + pd.Timedelta(days=3 * i)).date()),
              str((pd.Timestamp(INICIO_PRODUCCION) + pd.Timedelta(days=3 * i + 2)).date()))
         for i in range(10)]
POR_ID = {l.id: l for l in LOTES}

COLUMNAS_TARGET = ["y_salidas_prox_60m", "y_critica_prox_60m", "bicis_al_cierre",
                   "anclajes_al_cierre", "capacidad_en_snapshot"]

# columna alterada -> primer dia en que se altera
ALTERACION = {
    "salidas": INICIO_DERIVA,
    "salidas_lag_15m": INICIO_DERIVA,
    "salidas_ultima_hora": INICIO_DERIVA,
    "y_salidas_prox_60m": INICIO_DERIVA,
    "salidas_mismo_momento_ayer": INICIO_DERIVA + pd.Timedelta(days=1),
    "salidas_mismo_momento_semana_pasada": INICIO_DERIVA + pd.Timedelta(days=7),
}


def inducir_deriva(df: pd.DataFrame, factor: float = FACTOR_DERIVA) -> pd.DataFrame:
    """Aplica la alteracion documentada arriba. Determinista (sin azar)."""
    df = df.copy()
    f = pd.to_datetime(df["fecha"])
    for col, desde in ALTERACION.items():
        if col in df.columns:
            m = (f >= desde).to_numpy() & df[col].notna().to_numpy()
            df.loc[m, col] = np.floor(df.loc[m, col].astype("float64") * factor + 0.5)
    df["deriva_inducida"] = f >= INICIO_DERIVA
    return df


def a_entrada(df: pd.DataFrame) -> pd.DataFrame:
    """Filas de la OBT -> DataFrame con los tipos de la firma de MLflow."""
    X = df[columnas_entrada()].copy()
    X["fecha"] = pd.to_datetime(X["fecha"]).dt.strftime("%Y-%m-%d")
    for c in ("estacion_codigo", "periodo_del_dia", "tamano"):
        X[c] = X[c].astype(str)
    return X


def lote_de_fecha(fecha) -> str | None:
    f = pd.Timestamp(fecha)
    for l in LOTES:
        if pd.Timestamp(l.inicio) <= f <= pd.Timestamp(l.fin):
            return l.id
    return None
