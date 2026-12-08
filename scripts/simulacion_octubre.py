"""Simulacion de reentrenamiento sobre octubre (decide la estrategia de la produccion).

Escenario: deriva x1,5 en las salidas desde el 19-oct (como la de noviembre, pero
adelantada a un mes con etiquetas completas). Se entrena con datos hasta el 21-oct
(ultima franja con target conocido: franja_key <= 91 del 21) y se evalua en el
22-24 oct. Compara: champion sin reentrenar, reentrenar desde cero (ventanas de
7, 14, 28 y 56 dias) y continuar el boosting del champion (init_model). Control:
la misma comparacion sin deriva (octubre real).

Salida: docs/simulacion_reentrenamiento_octubre.csv (se reescribe tras cada
configuracion, asi que se puede revisar el avance).

    python scripts/simulacion_octubre.py
"""
from __future__ import annotations

import sys
import time
import warnings
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))
warnings.filterwarnings("ignore")

import mlflow.sklearn  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from lightgbm import LGBMRegressor  # noqa: E402
from sklearn.pipeline import Pipeline  # noqa: E402

from src import pipeline as P  # noqa: E402

SALIDA = RAIZ / "docs" / "simulacion_reentrenamiento_octubre.csv"
HILOS = 12
CORTE = pd.Timestamp("2026-10-21")      # ultimo dia de entrenamiento
INICIO_DERIVA = pd.Timestamp("2026-10-19")
EVAL = (pd.Timestamp("2026-10-22"), pd.Timestamp("2026-10-24"))
FRANJA_MAX_CORTE = 91                   # del 21-oct solo franjas con target ya conocido
SAL = ["salidas", "salidas_lag_15m", "salidas_ultima_hora", "salidas_mismo_momento_ayer",
       "salidas_mismo_momento_semana_pasada", "y_salidas_prox_60m"]
PARAMS_DESDE_CERO = dict(
    n_estimators=969, alpha=0.75, reg_lambda=0.033966478354121005, subsample_freq=1,
    num_leaves=252, subsample=0.9514508598218242, objective="quantile",
    colsample_bytree=0.6552604129512808, learning_rate=0.12889146652945377,
    min_child_samples=222)

# (estrategia, ventana_dias, peso, arboles_nuevos, tasa, escenario)
CONFIGS = [
    ("champion_sin_reentrenar", 0, 0, 0, 0.0, "deriva"),
    ("continuacion", 28, 5, 300, 0.05, "deriva"),
    ("continuacion", 14, 5, 300, 0.05, "deriva"),
    ("continuacion", 56, 5, 300, 0.05, "deriva"),
    ("champion_sin_reentrenar", 0, 0, 0, 0.0, "control_sin_deriva"),
    ("continuacion", 28, 5, 300, 0.05, "control_sin_deriva"),
    ("desde_cero", 7, 5, 0, 0.0, "deriva"),
    ("desde_cero", 14, 5, 0, 0.0, "deriva"),
    ("desde_cero", 28, 5, 0, 0.0, "deriva"),
    ("desde_cero", 56, 5, 0, 0.0, "deriva"),
]


def cargar_obt() -> pd.DataFrame:
    cache = RAIZ / "data" / "obt.parquet"
    desde = (CORTE - pd.Timedelta(days=60)).strftime("%Y-%m-%d")
    if cache.exists():
        obt = pd.read_parquet(cache, filters=[("fecha", ">=", pd.Timestamp(desde))])
    else:
        from src.datos import cargar_obt as _cargar
        obt = _cargar()
        obt = obt[obt["fecha"] >= desde]
    obt = obt[obt["y_salidas_prox_60m"].notna()].copy()
    obt["fecha"] = pd.to_datetime(obt["fecha"])
    return obt.reset_index(drop=True)


def inducir(obt: pd.DataFrame) -> pd.DataFrame:
    obt = obt.copy()
    m = (obt["fecha"] >= INICIO_DERIVA).to_numpy()
    for c in SAL:
        obt.loc[m, c] = np.floor(obt.loc[m, c].astype("float64") * 1.5 + 0.5)
    return obt


def entrada(d: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    x = d[cols].copy()
    x["fecha"] = x["fecha"].dt.strftime("%Y-%m-%d")
    for c in ("estacion_codigo", "periodo_del_dia", "tamano"):
        x[c] = x[c].astype(str)
    return x


def ventana(obt: pd.DataFrame, dias: int) -> pd.DataFrame:
    f = obt["fecha"]
    return obt[(f > CORTE - pd.Timedelta(days=dias)) & (f <= CORTE)
               & ~((f == CORTE) & (obt["franja_key"] > FRANJA_MAX_CORTE))]


def main() -> None:
    cols = P.columnas_entrada()
    base_obt = cargar_obt()
    obts = {"deriva": inducir(base_obt), "control_sin_deriva": base_obt}
    champ = mlflow.sklearn.load_model(str(RAIZ / "tests" / "fixtures" / "modelo"))
    prep = Pipeline(champ.steps[:-1])
    base = champ.steps[-1][1]
    filas = []
    for est, dias, peso, arboles, tasa, esc in CONFIGS:
        t0 = time.time()
        obt = obts[esc]
        ev = obt[(obt["fecha"] >= EVAL[0]) & (obt["fecha"] <= EVAL[1])]
        Xe, ye = entrada(ev, cols), ev["y_salidas_prox_60m"].to_numpy()
        n_tr = 0
        if est == "champion_sin_reentrenar":
            modelo = champ
        else:
            tr = ventana(obt, dias)
            n_tr = len(tr)
            Xt, yt = entrada(tr, cols), tr["y_salidas_prox_60m"].to_numpy()
            w = np.where(tr["fecha"] >= INICIO_DERIVA, float(peso), 1.0)
            if est == "desde_cero":
                modelo = P.crear_pipeline("lightgbm", **PARAMS_DESDE_CERO)
                modelo.set_params(modelo__n_jobs=HILOS)
                modelo.fit(Xt, yt, modelo__sample_weight=w)
            else:
                p = base.get_params()
                p.update(n_estimators=arboles, learning_rate=tasa, n_jobs=HILOS)
                nuevo = LGBMRegressor(**p).fit(prep.transform(Xt), yt, sample_weight=w,
                                               init_model=base.booster_)
                modelo = Pipeline(champ.steps[:-1] + [("modelo", nuevo)])
        pred = modelo.predict(Xe)
        filas.append(dict(estrategia=est, ventana_dias=dias, peso_produccion=peso,
                          arboles_nuevos=arboles, tasa=tasa, escenario=esc,
                          filas_entrenamiento=n_tr,
                          costo_3a1=P.costo_asimetrico(ye, pred),
                          mae=float(np.mean(np.abs(ye - pred))),
                          segundos=round(time.time() - t0, 1)))
        pd.DataFrame(filas).to_csv(SALIDA, index=False)
        print(filas[-1], flush=True)
    print("listo:", SALIDA)


if __name__ == "__main__":
    main()
