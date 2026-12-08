"""Calibra los umbrales de desempeno con lotes de 3 dias del test (octubre 2026).

El champion no vio octubre (es el hold-out del PSet #3). Se parte en lotes de
3 dias (el mismo tamano que los lotes de produccion) y se mide la variacion
del costo 3:1 y del MAE entre lotes. Escribe monitoreo/umbrales.json.

    python monitoreo/calibrar_umbrales.py --modelo tests/fixtures/modelo
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

from src import pipeline as P  # noqa: E402
from src.datos import TARGET, cargar_obt, separar_train_test  # noqa: E402
from src.lotes import a_entrada  # noqa: E402

CV = {"mae_cv_media": 1.75734, "mae_cv_std": 0.02605,
      "costo_cv_media": 2.38889, "costo_cv_std": 0.04918}  # run c9d52966 (PSet #3)


def lotes_del_test(modelo, dias_por_lote: int = 3) -> pd.DataFrame:
    _, test = separar_train_test(cargar_obt())
    perfil = __import__("joblib").load(RAIZ / "api" / "respaldo" / "perfil_estacional.joblib")
    dias = sorted(test["fecha"].unique())
    filas = []
    for i in range(0, len(dias) - dias_por_lote + 1, dias_por_lote):
        d = test[test["fecha"].isin(dias[i:i + dias_por_lote])]
        X = a_entrada(d)
        y = d[TARGET].to_numpy()
        yhat = modelo.predict(X)
        filas.append({"inicio": str(dias[i])[:10], "filas": len(d),
                      "mae": float(np.mean(np.abs(y - yhat))),
                      "costo_modelo": P.costo_asimetrico(y, yhat),
                      "costo_linea_base": P.costo_asimetrico(y, perfil.predict(X))})
    return pd.DataFrame(filas)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--modelo", default=str(RAIZ / "tests" / "fixtures" / "modelo"))
    a = ap.parse_args()
    import mlflow.sklearn
    lotes = lotes_del_test(mlflow.sklearn.load_model(a.modelo))
    print(lotes.round(3).to_string(index=False))
    u = {
        **CV,
        "mae_cv_umbral": CV["mae_cv_media"] + 2 * CV["mae_cv_std"],
        "costo_lote_media": float(lotes["costo_modelo"].mean()),
        "costo_lote_std": float(lotes["costo_modelo"].std(ddof=1)),
        "mae_lote_media": float(lotes["mae"].mean()),
        "mae_lote_std": float(lotes["mae"].std(ddof=1)),
        "lotes_consecutivos": 2,
        "psi_advertencia": 0.10, "psi_alerta": 0.25,
        "faltantes_pct": 5.0, "no_vistas_pct": 1.0,
        "latencia_p95_ms_por_1000": 2000.0, "tasa_5xx": 0.01, "disponibilidad": 0.99,
        "calibrado_con": "lotes de 3 dias de octubre 2026 (test del PSet #3), champion v1",
    }
    u["costo_lote_umbral"] = u["costo_lote_media"] + 2 * u["costo_lote_std"]
    falsas_cv = int((lotes["mae"] > u["mae_cv_umbral"]).sum())
    print(f"\nlotes de octubre sobre el umbral MAE de la CV ({u['mae_cv_umbral']:.3f}): {falsas_cv} de {len(lotes)}")
    print(f"umbral de costo por lote: {u['costo_lote_umbral']:.3f}")
    (RAIZ / "monitoreo" / "umbrales.json").write_text(json.dumps(u, indent=1), encoding="utf-8")
    lotes.to_csv(RAIZ / "monitoreo" / "calibracion_lotes_octubre.csv", index=False)


if __name__ == "__main__":
    main()
