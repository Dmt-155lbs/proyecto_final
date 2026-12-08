"""Contrafactual: que habria costado cada version del modelo en cada lote de noviembre.

Evalua las versiones 1, 3 y 4 de models:/ecobici-modelo en los lotes etiquetados
L07 a L10 (con deriva). `en_muestra` marca los lotes que la version ya habia visto
al entrenar (su costo ahi es optimista y no cuenta como evidencia).

    MLFLOW_TRACKING_URI=http://localhost:5000 python scripts/contrafactual_modelos.py
"""
from __future__ import annotations

import os
import sys
import warnings
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))
warnings.filterwarnings("ignore")
os.environ.setdefault("MLFLOW_TRACKING_URI", "http://localhost:5000")

import mlflow  # noqa: E402
import mlflow.sklearn  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from src import pipeline as P  # noqa: E402
from src.reentrenar import lote_etiquetado  # noqa: E402

SALIDA = RAIZ / "docs" / "contrafactual_modelos.csv"
LOTES = ["L07", "L08", "L09", "L10"]
VERSIONES = [1, 3, 4]
# lotes que cada version vio al entrenar (v1: hasta el 31-oct, ninguno de noviembre)
VISTOS = {1: set(), 3: {"L07"}, 4: {"L07", "L08", "L09"}}


def main() -> None:
    mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
    cols = P.columnas_entrada()
    from src.lotes import a_entrada
    datos = {}
    for l in LOTES:
        d = lote_etiquetado(l)
        datos[l] = (a_entrada(d), d["y_salidas_prox_60m"].to_numpy(dtype="float64"))
    filas = []
    for v in VERSIONES:
        modelo = mlflow.sklearn.load_model(f"models:/ecobici-modelo/{v}")
        for l in LOTES:
            X, y = datos[l]
            pred = modelo.predict(X[cols])
            filas.append(dict(lote_id=l, version=v, costo_3a1=P.costo_asimetrico(y, pred),
                              mae=float(np.mean(np.abs(y - pred))), en_muestra=l in VISTOS[v]))
            print(filas[-1], flush=True)
    pd.DataFrame(filas).to_csv(SALIDA, index=False)
    print("listo:", SALIDA)


if __name__ == "__main__":
    main()
