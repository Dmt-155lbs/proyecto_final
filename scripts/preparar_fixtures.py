"""Genera los archivos fijos que usan la API, las pruebas y el monitoreo.

Se corre UNA vez (ya estan versionados); queda en el repo para que cualquiera
pueda regenerarlos y ver de donde salen.

    python scripts/preparar_fixtures.py --modelo <ruta MLmodel del champion o models:/ecobici-modelo@champion>

Salidas:
  tests/fixtures/modelo/                copia del champion (mlflow.sklearn.save_model) para CI
  tests/fixtures/muestra_test.parquet   muestra fija de 20 000 filas del test (octubre 2026)
  tests/fixtures/metricas_registradas.json  metricas del run en MLflow + tolerancia
  api/respaldo/perfil_estacional.joblib linea base de negocio (PSet #1) ajustada con el train
  monitoreo/referencia.parquet          muestra del train (distribucion de referencia para la deriva)

Necesita la OBT: data/obt.parquet (cache de src.datos.cargar_obt) o Snowflake.
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path

import numpy as np
import pandas as pd

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

from src import pipeline as P  # noqa: E402
from src.datos import TARGET, cargar_obt, separar_train_test  # noqa: E402

SEMILLA = 42
N_MUESTRA = 20_000
N_REFERENCIA = 200_000
N_BOOT = 2000


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--modelo", required=True)
    ap.add_argument("--run-metricas", required=True,
                    help="JSON con las metricas del run del champion (exportadas de MLflow)")
    a = ap.parse_args()

    import mlflow.sklearn
    import joblib

    obt = cargar_obt()
    train, test = separar_train_test(obt)
    cols = P.columnas_entrada()
    print(f"train {len(train):,} | test {len(test):,}")

    # 1. copia del modelo para CI
    destino = RAIZ / "tests" / "fixtures" / "modelo"
    if destino.exists():
        shutil.rmtree(destino)
    modelo = mlflow.sklearn.load_model(a.modelo)
    ejemplo = test[cols].head(5).copy()
    ejemplo["fecha"] = ejemplo["fecha"].dt.strftime("%Y-%m-%d")
    for c in ("estacion_codigo", "periodo_del_dia", "tamano"):
        ejemplo[c] = ejemplo[c].astype(str)
    from mlflow.models import infer_signature
    firma = infer_signature(ejemplo, np.asarray(modelo.predict(ejemplo), dtype="float64"))
    origen = json.loads(Path(a.run_metricas).read_text(encoding="utf-8"))
    mlflow.sklearn.save_model(modelo, str(destino), signature=firma, input_example=ejemplo,
                              metadata={"run_id_origen": origen["run_id"],
                                        "version_origen": origen["version"]})
    # el MLmodel guardado trae run_id vacio: se anota el del registry para la trazabilidad
    mlm = destino / "MLmodel"
    texto = mlm.read_text(encoding="utf-8")
    if "run_id:" not in texto:
        texto += f"run_id: {origen['run_id']}\n"
    mlm.write_text(texto, encoding="utf-8")

    # 2. muestra fija del test + metrica reproducible
    m = test.sample(N_MUESTRA, random_state=SEMILLA).sort_values(
        ["fecha", "franja_key", "estacion_codigo"]).reset_index(drop=True)
    keep = cols + [TARGET, "bicis_al_cierre"]
    m = m[keep]
    m.to_parquet(RAIZ / "tests" / "fixtures" / "muestra_test.parquet", index=False)
    Xm = m[cols].copy()
    Xm["fecha"] = Xm["fecha"].dt.strftime("%Y-%m-%d")
    for c in ("estacion_codigo", "periodo_del_dia", "tamano"):
        Xm[c] = Xm[c].astype(str)
    yhat = modelo.predict(Xm)
    y = m[TARGET].to_numpy()
    mae = float(np.mean(np.abs(y - yhat)))
    costo = P.costo_asimetrico(y, yhat)
    rng = np.random.default_rng(SEMILLA)
    idx = rng.integers(0, len(y), size=(N_BOOT, len(y)))
    boot_mae = np.abs(y[idx] - yhat[idx]).mean(axis=1)
    e = y[idx] - yhat[idx]
    boot_costo = (3 * np.clip(e, 0, None) + np.clip(-e, 0, None)).mean(axis=1)
    out = {
        "run_id": origen["run_id"], "version": origen["version"],
        "test_mae_registrado": origen["test_mae"],
        "test_costo_asimetrico_registrado": origen["test_costo_asimetrico"],
        "cv_mae_media": origen["cv_mae_media"], "cv_mae_std": origen["cv_mae_std"],
        "cv_costo_asimetrico_media": origen["cv_costo_asimetrico_media"],
        "cv_costo_asimetrico_std": origen["cv_costo_asimetrico_std"],
        "muestra_filas": N_MUESTRA, "muestra_semilla": SEMILLA,
        "muestra_mae": mae, "muestra_costo_asimetrico": costo,
        "muestra_mae_se_bootstrap": float(boot_mae.std()),
        "muestra_costo_se_bootstrap": float(boot_costo.std()),
        "tolerancia_regla": "3 errores estandar bootstrap de la muestra (99,7 % si el modelo es el mismo)",
    }
    (RAIZ / "tests" / "fixtures" / "metricas_registradas.json").write_text(
        json.dumps(out, indent=1), encoding="utf-8")
    print(json.dumps(out, indent=1))

    # 3. respaldo: perfil estacional ajustado con TODO el train (igual que en el PSet #3)
    perfil = P.PerfilEstacionalRegressor().fit(train[cols], train[TARGET])
    (RAIZ / "api" / "respaldo").mkdir(parents=True, exist_ok=True)
    joblib.dump(perfil, RAIZ / "api" / "respaldo" / "perfil_estacional.joblib", compress=3)
    yb = perfil.predict(Xm)
    print(f"respaldo en la muestra: MAE {np.mean(np.abs(y - yb)):.4f} | costo {P.costo_asimetrico(y, yb):.4f}")

    # 4. referencia para la deriva: muestra estratificada por dia del train + prediccion del champion
    frac = N_REFERENCIA / len(train)
    ref = (train.groupby("fecha", group_keys=False, observed=True)
           .sample(frac=frac, random_state=SEMILLA))
    ref = ref[keep].reset_index(drop=True)
    Xr = ref[cols].copy()
    Xr["fecha"] = Xr["fecha"].dt.strftime("%Y-%m-%d")
    for c in ("estacion_codigo", "periodo_del_dia", "tamano"):
        Xr[c] = Xr[c].astype(str)
    ref["prediccion"] = modelo.predict(Xr)
    ref.to_parquet(RAIZ / "monitoreo" / "referencia.parquet", index=False)
    print(f"referencia: {len(ref):,} filas")


if __name__ == "__main__":
    main()
