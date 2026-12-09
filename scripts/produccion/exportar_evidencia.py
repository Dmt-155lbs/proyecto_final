"""Exporta la evidencia de la simulacion a CSV (columnas en minuscula).

    python scripts/produccion/exportar_evidencia.py --dir docs [--con-entradas]

Snowflake (ECOBICI.PRODUCCION):
    PREDICCIONES      -> predicciones.csv (columnas esenciales, va al repo) y
                         predicciones_completo.csv.gz (tabla completa; ENTRADAS solo con --con-entradas)
    MONITOREO         -> monitoreo.csv
    ALERTAS           -> alertas.csv
    REENTRENAMIENTOS  -> reentrenamientos_snowflake.csv
MLflow (MLFLOW_TRACKING_URI, por defecto http://localhost:5000; experimento 'ecobici-rebalanceo'):
    todas las corridas                    -> corridas.csv
    corridas con tags.fase=reentrenamiento -> reentrenamientos.csv

Cada exportacion va en su propio try/except: si una falla se informa y se sigue.
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ))

import pandas as pd  # noqa: E402

from src.datos import consulta_en  # noqa: E402

EXPERIMENTO = "ecobici-rebalanceo"
LIMITE_MB = 95
ORDEN = {"MONITOREO": "lote_id, tipo, metrica, feature",
         "ALERTAS": "lote_id, ts_alerta",
         "REENTRENAMIENTOS": "ts"}


def _mb(ruta: Path) -> float:
    return ruta.stat().st_size / 1e6


def exportar_predicciones(destino: Path, con_entradas: bool) -> None:
    """predicciones.csv (va al repo) lleva una fila por prediccion con las columnas que
    usan los notebooks; nombre/alias/run_id salen de modelo_version (corridas.csv) y la
    latencia por solicitud esta en MONITOREO. La tabla completa va a
    predicciones_completo.csv.gz (no va a git; vive en Snowflake)."""
    cols = ("ID_PREDICCION, TS_PREDICCION, LOTE_ID, ESTACION_CODIGO, FECHA, FRANJA_KEY, "
            + ("ENTRADAS, " if con_entradas else "")
            + "PREDICCION, DECISION, BICIS_A_REPONER, MODELO_NOMBRE, MODELO_VERSION, MODELO_ALIAS, "
              "RUN_ID, RESPALDO, LATENCIA_MS, N_SOLICITUD")
    df = consulta_en(f"SELECT {cols} FROM ECOBICI.PRODUCCION.PREDICCIONES ORDER BY LOTE_ID, TS_PREDICCION, ESTACION_CODIGO")
    completo = destino / "predicciones_completo.csv.gz"
    df.to_csv(completo, index=False, compression="gzip")
    c = df[["lote_id", "estacion_codigo", "fecha", "franja_key", "prediccion", "decision",
            "bicis_a_reponer", "modelo_version", "respaldo"]].copy()
    c["prediccion"] = c["prediccion"].round(3)
    c["respaldo"] = c["respaldo"].astype(int)
    csv = destino / "predicciones.csv"
    c.to_csv(csv, index=False)
    print(f"  predicciones: {len(df):,} filas -> {csv.name} ({_mb(csv):.1f} MB) "
          f"y {completo.name} ({_mb(completo):.1f} MB)")
    if _mb(csv) > LIMITE_MB:
        print(f"  AVISO: {csv.name} supera {LIMITE_MB} MB; GitHub rechaza archivos de mas de 100 MB.")


def exportar_tabla(tabla: str, archivo: str, destino: Path) -> None:
    df = consulta_en(f"SELECT * FROM ECOBICI.PRODUCCION.{tabla} ORDER BY {ORDEN[tabla]}")
    df.to_csv(destino / archivo, index=False)
    print(f"  {tabla}: {len(df):,} filas -> {archivo}")


def exportar_mlflow(destino: Path) -> None:
    import mlflow

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5000"))
    runs = mlflow.search_runs(experiment_names=[EXPERIMENTO], output_format="pandas")
    # orden de columnas fijo (search_runs no lo garantiza) para que los diffs sean legibles
    fijas = [c for c in runs.columns if "." not in c]
    runs = runs[fijas + sorted(c for c in runs.columns if "." in c)]
    runs.to_csv(destino / "corridas.csv", index=False)
    print(f"  MLflow: {len(runs):,} corridas -> corridas.csv")
    if "tags.fase" in runs.columns:
        ree = runs[runs["tags.fase"] == "reentrenamiento"]
    else:
        ree = runs.iloc[0:0]
        print("  AVISO: ninguna corrida tiene el tag 'fase'.")
    ree.to_csv(destino / "reentrenamientos.csv", index=False)
    print(f"  MLflow: {len(ree):,} corridas de reentrenamiento -> reentrenamientos.csv")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dir", default="docs", help="carpeta de salida (relativa a la raiz del repo)")
    ap.add_argument("--con-entradas", action="store_true", help="incluye la columna ENTRADAS (JSON, pesada)")
    a = ap.parse_args()
    destino = Path(a.dir)
    if not destino.is_absolute():
        destino = RAIZ / destino
    destino.mkdir(parents=True, exist_ok=True)

    tareas = [
        ("PREDICCIONES", lambda: exportar_predicciones(destino, a.con_entradas)),
        ("MONITOREO", lambda: exportar_tabla("MONITOREO", "monitoreo.csv", destino)),
        ("ALERTAS", lambda: exportar_tabla("ALERTAS", "alertas.csv", destino)),
        ("REENTRENAMIENTOS (Snowflake)",
         lambda: exportar_tabla("REENTRENAMIENTOS", "reentrenamientos_snowflake.csv", destino)),
        ("MLflow", lambda: exportar_mlflow(destino)),
    ]
    fallos = []
    for nombre, fn in tareas:
        print(f"[{nombre}]")
        try:
            fn()
        except Exception as e:
            fallos.append(nombre)
            print(f"  ERROR en {nombre}: {type(e).__name__}: {str(e)[:300]}")
    print(f"\nListo en {destino}." + (f" Fallaron: {', '.join(fallos)}." if fallos else " Todo exportado."))
    return 1 if fallos else 0


if __name__ == "__main__":
    sys.exit(main())
