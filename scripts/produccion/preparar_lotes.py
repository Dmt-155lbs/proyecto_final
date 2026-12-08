"""Materializa los lotes de la simulacion en Snowflake (ECOBICI.PRODUCCION).

Lee de la OBT las filas de noviembre 2026 (posteriores al corte del
entrenamiento), aplica la deriva inducida a L07-L10 (src/lotes.py) y escribe:
    LOTES          definicion de cada lote
    LOTES_ENTRADA  lo que recibe la API (features + bicis_disponibles)
    LOTES_TARGET   el objetivo y el inventario GBFS (solo se usa al llegar el target)

    python scripts/produccion/preparar_lotes.py
"""
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ))

import pandas as pd  # noqa: E402

from src.datos import COLUMNAS, TABLA_OBT, consulta, ejecutar, escribir  # noqa: E402
from src.lotes import (COLUMNAS_TARGET, FIN_PRODUCCION, INICIO_PRODUCCION, LOTES,  # noqa: E402
                       inducir_deriva, lote_de_fecha)
from src.pipeline import columnas_entrada  # noqa: E402


def main():
    ejecutar((RAIZ / "sql" / "produccion.sql").read_text(encoding="utf-8"))
    df = consulta(f"""SELECT {", ".join(COLUMNAS)} FROM {TABLA_OBT}
                      WHERE fecha BETWEEN '{INICIO_PRODUCCION}' AND '{FIN_PRODUCCION}'
                      ORDER BY fecha, franja_key, estacion_codigo""")
    df["fecha"] = pd.to_datetime(df["fecha"])
    for c in df.columns:
        if df[c].dtype == object and c not in ("estacion_codigo", "tamano", "periodo_del_dia"):
            df[c] = pd.to_numeric(df[c].map({True: 1, False: 0}).where(df[c].notna(), None),
                                  errors="coerce")
    print(f"OBT noviembre: {len(df):,} filas, {df['fecha'].nunique()} dias, "
          f"{df['estacion_codigo'].nunique()} estaciones, "
          f"con inventario GBFS: {df['bicis_al_cierre'].notna().mean():.1%}")
    df = inducir_deriva(df)
    df["lote_id"] = df["fecha"].map(lote_de_fecha)
    df = df[df["lote_id"].notna()]
    df["fecha"] = df["fecha"].dt.date
    llaves = ["lote_id", "estacion_codigo", "fecha", "franja_key"]
    entrada = df[["lote_id"] + columnas_entrada() + ["bicis_al_cierre", "deriva_inducida"]] \
        .rename(columns={"bicis_al_cierre": "bicis_disponibles"})
    target = df[llaves + COLUMNAS_TARGET + ["deriva_inducida"]]
    lotes = pd.DataFrame([{"lote_id": l.id, "inicio": pd.Timestamp(l.inicio).date(),
                           "fin": pd.Timestamp(l.fin).date(), "deriva_inducida": l.deriva,
                           "descripcion": ("demanda de salidas x1.5 (src/lotes.py)" if l.deriva
                                           else "datos reales sin alterar")} for l in LOTES])
    print("LOTES", escribir(lotes, "LOTES", reemplazar=True))
    print("LOTES_ENTRADA", escribir(entrada, "LOTES_ENTRADA", reemplazar=True))
    print("LOTES_TARGET", escribir(target, "LOTES_TARGET", reemplazar=True))
    print(df.groupby("lote_id").agg(filas=("franja_key", "size"),
                                    salidas_media=("salidas", "mean"),
                                    y_media=("y_salidas_prox_60m", "mean"),
                                    gbfs=("bicis_al_cierre", lambda s: s.notna().mean())).round(3))


if __name__ == "__main__":
    main()
