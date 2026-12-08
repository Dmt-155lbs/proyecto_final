"""Reentrenamiento del modelo (lo ejecuta kestra/reentrenamiento.yml).

1. Arma el conjunto de entrenamiento con una VENTANA MOVIL de 28 dias que
   termina en el ultimo lote cuyo target ya llego (sin el lote de evaluacion),
   con PESO 5 en los dias de produccion etiquetados. Justificacion (notebook
   06_simulacion_produccion, simulacion sobre octubre con deriva x1,5): 28 dias
   conservan 4 ciclos semanales completos y el peso deja que los lotes recientes
   marquen el nivel; con 7-14 dias el challenger empeora.
2. Reentrena con la MISMA preparacion (src/pipeline.py, la ya ajustada del
   champion) y sus hiperparametros, CONTINUANDO el boosting: 300 arboles nuevos
   (tasa 0,05) sobre los del champion. No se repite el tuning. Ver continuar().
3. Registra la corrida en MLflow con tag fase=reentrenamiento y el motivo.
4. Registra el modelo como nueva version de ecobici-modelo con alias challenger.
5. Evalua champion y challenger en el lote etiquetado mas reciente, que ninguno
   de los dos vio, y aplica la regla de promocion (seccion 4):
       promover si costo_champion - costo_challenger > sd del costo en la CV
   La promocion NO ocurre aqui: la decide una persona (pausa en Kestra) y la
   ejecuta src/reentrenar.py promover.

    python -m src.reentrenar entrenar --motivo "..." --lote-fin L07 --lote-eval L08
    python -m src.reentrenar promover --version 2 --comentario "..."
    python -m src.reentrenar rechazar --version 2 --comentario "..."
    python -m src.reentrenar rollback --version 1
"""
from __future__ import annotations

import argparse
import ast
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src import pipeline as P  # noqa: E402
from src.datos import COLUMNAS, TABLA_OBT, TARGET, consulta, consulta_en, ejecutar, escribir, huella  # noqa: E402
from src.lotes import INICIO_PRODUCCION, POR_ID, a_entrada  # noqa: E402

NOMBRE_MODELO = os.environ.get("MODELO_NOMBRE", "ecobici-modelo")
EXPERIMENTO = os.environ.get("PSET_EXPERIMENTO", "ecobici-rebalanceo")
VENTANA_DIAS = int(os.environ.get("REENTRENO_VENTANA_DIAS", "28"))
PESO_PRODUCCION = float(os.environ.get("REENTRENO_PESO_PRODUCCION", "5"))
HILOS = int(os.environ.get("PSET_HILOS", "-1"))
ARBOLES_NUEVOS = int(os.environ.get("REENTRENO_ARBOLES", "300"))
TASA_NUEVOS = float(os.environ.get("REENTRENO_TASA", "0.05"))


def _cliente():
    import mlflow
    from mlflow import MlflowClient
    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    return mlflow, MlflowClient()


def params_champion(cliente) -> tuple[dict, object]:
    v = cliente.get_model_version_by_alias(NOMBRE_MODELO, "champion")
    run = cliente.get_run(v.run_id)
    params = {}
    for k, val in run.data.params.items():
        if k.startswith("modelo__"):
            try:
                params[k[len("modelo__"):]] = ast.literal_eval(val)
            except (ValueError, SyntaxError):
                params[k[len("modelo__"):]] = val
    return params, v


def _booleanos_a_numero(df: pd.DataFrame) -> pd.DataFrame:
    """Booleanos de Snowflake -> 0/1 (dtype bool sin nulos, u object con nulos)."""
    for c in df.columns:
        if df[c].dtype == bool or (df[c].dtype == object and c not in
                                   ("estacion_codigo", "tamano", "periodo_del_dia", "origen", "lote_id")):
            df[c] = pd.to_numeric(df[c].map({True: 1, False: 0}).where(df[c].notna(), None),
                                  errors="coerce")
    return df


def armar_ventana(lote_fin: str) -> tuple[pd.DataFrame, np.ndarray, dict]:
    """Train = [fin - VENTANA_DIAS + 1, fin], historico de la OBT + lotes etiquetados."""
    fin = pd.Timestamp(POR_ID[lote_fin].fin)
    inicio = fin - pd.Timedelta(days=VENTANA_DIAS - 1)
    partes = []
    if inicio < pd.Timestamp(INICIO_PRODUCCION):
        h = consulta(f"""SELECT {", ".join(COLUMNAS)} FROM {TABLA_OBT}
                         WHERE fecha BETWEEN '{inicio.date()}' AND '{pd.Timestamp(INICIO_PRODUCCION).date() - pd.Timedelta(days=1)}'""")
        h["origen"] = "historico"
        partes.append(h)
    # lotes de produccion con target (incluye la deriva inducida: es lo que se observo)
    e = consulta_en(f"""SELECT e.*, t.y_salidas_prox_60m FROM LOTES_ENTRADA e
                        JOIN LOTES_TARGET t USING (lote_id, estacion_codigo, fecha, franja_key)
                        WHERE e.fecha BETWEEN '{max(inicio, pd.Timestamp(INICIO_PRODUCCION)).date()}'
                          AND '{fin.date()}'""")
    e["origen"] = "produccion"
    partes.append(e)
    df = pd.concat(partes, ignore_index=True)
    df["fecha"] = pd.to_datetime(df["fecha"])
    df = df[df[TARGET].notna()]
    # purga: las ultimas franjas del ultimo dia miran 60 min hacia el lote de evaluacion
    df = df[~((df["fecha"] == fin) & (df["franja_key"] > 91))]
    df = _booleanos_a_numero(df)
    w = np.where(df["origen"] == "produccion", PESO_PRODUCCION, 1.0)
    meta = {"datos_tabla_origen": f"{TABLA_OBT} + ECOBICI.PRODUCCION.LOTES_*",
            "datos_fecha_inicio": str(inicio.date()), "datos_fecha_corte": str(fin.date()),
            "datos_filas": int(len(df)), "datos_filas_produccion": int((w > 1).sum()),
            "datos_hash": huella(df[["estacion_codigo", "fecha", "franja_key", TARGET]]),
            "ventana_dias": VENTANA_DIAS, "peso_produccion": PESO_PRODUCCION,
            "datos_conjunto": f"reentrenamiento_hasta_{lote_fin}"}
    return df, w, meta


def lote_etiquetado(lote: str) -> pd.DataFrame:
    d = consulta_en(f"""SELECT e.*, t.y_salidas_prox_60m FROM LOTES_ENTRADA e
                        JOIN LOTES_TARGET t USING (lote_id, estacion_codigo, fecha, franja_key)
                        WHERE e.lote_id = '{lote}'""")
    d["fecha"] = pd.to_datetime(d["fecha"])
    return _booleanos_a_numero(d[d[TARGET].notna()].copy())


def continuar(champion, X: pd.DataFrame, y: np.ndarray, w: np.ndarray):
    """Challenger = champion + ARBOLES_NUEVOS arboles ajustados con la ventana reciente.

    La preparacion (features derivadas, perfil estacional, imputacion, escalado,
    one-hot) es la del champion, ya ajustada: se reutiliza tal cual (mismo
    src/pipeline.py, sin reajustar). El LightGBM conserva sus hiperparametros
    (cuantil 0,75, 252 hojas, min_child 222, colsample 0,66...) y continua el
    boosting desde los arboles del champion (init_model) con una tasa menor.
    No se repite el tuning: ARBOLES_NUEVOS y TASA_NUEVOS se fijaron antes de la
    produccion con la simulacion de octubre (notebook 06). Reentrenar desde cero
    con 7-56 dias PERDIA contra el champion (le faltan los 13 meses de historia).
    """
    from lightgbm import LGBMRegressor
    from sklearn.pipeline import Pipeline

    prep = Pipeline(champion.steps[:-1])
    base = champion.steps[-1][1]
    p = base.get_params()
    p.update(n_estimators=ARBOLES_NUEVOS, learning_rate=TASA_NUEVOS, n_jobs=HILOS)
    nuevo = LGBMRegressor(**p).fit(prep.transform(X), y, sample_weight=w,
                                   init_model=base.booster_)
    return Pipeline(champion.steps[:-1] + [("modelo", nuevo)])


def regla_promocion(costo_champion: float, costo_challenger: float, sd_cv: float) -> bool:
    """Seccion 4: el challenger supera al champion por mas de una sd de la CV (costo 3:1)."""
    return (costo_champion - costo_challenger) > sd_cv


def entrenar(motivo: str, lote_fin: str, lote_eval: str, lote_disparo: str = "") -> dict:
    mlflow, cliente = _cliente()
    import mlflow.sklearn
    from mlflow.models import infer_signature

    if not lote_eval:  # disparo por calendario: el lote etiquetado mas reciente
        r = consulta_en("SELECT MAX(lote_id) AS l FROM MONITOREO WHERE tipo = 'desempeno'")
        lote_eval = r["l"].iloc[0] if len(r) and r["l"].iloc[0] else None
        if not lote_eval:
            raise SystemExit("no hay lotes etiquetados todavia: nada que reentrenar")
        ids = sorted(POR_ID)
        lote_fin = ids[ids.index(lote_eval) - 1]
        print(f"calendario: entrena hasta {lote_fin}, evalua en {lote_eval}")
    params, v_champ = params_champion(cliente)
    run_champ = cliente.get_run(v_champ.run_id)
    sd_cv = float(run_champ.data.metrics.get("cv_costo_asimetrico_std", 0.049))
    df, w, meta = armar_ventana(lote_fin)
    print(f"ventana {meta['datos_fecha_inicio']} .. {meta['datos_fecha_corte']}: {len(df):,} filas "
          f"({meta['datos_filas_produccion']:,} de produccion con peso {PESO_PRODUCCION})", flush=True)
    X, y = a_entrada(df), df[TARGET].to_numpy(float)
    ev = lote_etiquetado(lote_eval)
    Xe, ye = a_entrada(ev), ev[TARGET].to_numpy(float)

    mlflow.set_experiment(EXPERIMENTO)
    nombre = f"reentrenamiento_{lote_disparo or lote_eval}"
    with mlflow.start_run(run_name=nombre) as run:
        mlflow.set_tags({"fase": "reentrenamiento", "motivo": motivo, "familia": "boosting",
                         "modelo": "lightgbm", "target": TARGET, "lote_disparo": lote_disparo,
                         "lote_evaluacion": lote_eval, "champion_previo_version": str(v_champ.version),
                         "champion_previo_run_id": v_champ.run_id,
                         "git_commit": os.environ.get("GIT_COMMIT", "?")})
        mlflow.log_params({f"modelo__{k}": v for k, v in params.items()})
        mlflow.log_params(meta)
        t0 = time.time()
        champion = mlflow.sklearn.load_model(f"models:/{NOMBRE_MODELO}@champion")
        pipe = continuar(champion, X, y, w)
        mlflow.log_params({"estrategia": "continuacion", "arboles_nuevos": ARBOLES_NUEVOS,
                           "tasa_aprendizaje_nuevos": TASA_NUEVOS})
        mlflow.log_metric("seg_entrenamiento", time.time() - t0)
        print(f"entrenado en {time.time() - t0:.0f} s", flush=True)

        r_ch = P.metricas(ye, champion.predict(Xe))
        r_new = P.metricas(ye, pipe.predict(Xe))
        recomienda = regla_promocion(r_ch["costo_asimetrico"], r_new["costo_asimetrico"], sd_cv)
        mlflow.log_metrics({f"eval_{k}": v for k, v in r_new.items()})
        mlflow.log_metrics({f"eval_champion_{k}": v for k, v in r_ch.items()})
        mlflow.log_metric("regla_umbral_sd_cv", sd_cv)
        mlflow.set_tag("regla_recomienda_promover", str(recomienda))
        ejemplo = X.head(5)
        firma = infer_signature(ejemplo, np.asarray(pipe.predict(ejemplo), dtype="float64"))
        info = mlflow.sklearn.log_model(pipe, name="modelo", signature=firma, input_example=ejemplo)
        mv = mlflow.register_model(info.model_uri, NOMBRE_MODELO,
                                   tags={"fase": "reentrenamiento", "motivo": motivo[:250]})
        cliente.set_registered_model_alias(NOMBRE_MODELO, "challenger", mv.version)
        run_id = run.info.run_id

    res = {"run_id": run_id, "version_challenger": str(mv.version),
           "version_champion": str(v_champ.version), "lote_evaluacion": lote_eval,
           "costo_champion": r_ch["costo_asimetrico"], "costo_challenger": r_new["costo_asimetrico"],
           "mae_champion": r_ch["mae"], "mae_challenger": r_new["mae"],
           "umbral_sd_cv": sd_cv, "regla_recomienda": bool(recomienda)}
    _registrar(lote_disparo or lote_eval, motivo, res, "pendiente" if recomienda else "rechazado_por_regla",
               "" if recomienda else "la mejora no supera una sd de la CV")
    if not recomienda:
        cliente.set_tag(run_id, "decision", "rechazado_por_regla")
    return res


def _registrar(lote_disparo, motivo, r: dict, decision: str, comentario: str):
    fila = pd.DataFrame([{"ts": datetime.now(timezone.utc).replace(tzinfo=None),
                          "lote_disparo": lote_disparo, "motivo": motivo[:1000],
                          "run_id": r["run_id"], "version_challenger": r["version_challenger"],
                          "version_champion": r["version_champion"],
                          "lote_evaluacion": r["lote_evaluacion"],
                          "costo_champion": r["costo_champion"], "costo_challenger": r["costo_challenger"],
                          "mae_champion": r["mae_champion"], "mae_challenger": r["mae_challenger"],
                          "regla_recomienda": r["regla_recomienda"], "decision": decision,
                          "comentario": comentario[:1000]}])
    ejecutar(f"DELETE FROM REENTRENAMIENTOS WHERE run_id = '{r['run_id']}';")
    escribir(fila, "REENTRENAMIENTOS")


def decidir(version: str, aprobar: bool, comentario: str) -> dict:
    """Despues de la pausa de Kestra: mueve (o no) el alias champion."""
    mlflow, cliente = _cliente()
    v = cliente.get_model_version(NOMBRE_MODELO, version)
    previo = cliente.get_model_version_by_alias(NOMBRE_MODELO, "champion")
    fila = consulta_en(f"SELECT * FROM REENTRENAMIENTOS WHERE run_id = '{v.run_id}'")
    r = fila.iloc[0].to_dict() if len(fila) else {
        "lote_disparo": "", "motivo": "", "run_id": v.run_id, "version_challenger": version,
        "version_champion": previo.version, "lote_evaluacion": "", "costo_champion": None,
        "costo_challenger": None, "mae_champion": None, "mae_challenger": None,
        "regla_recomienda": None}
    if aprobar:
        cliente.set_registered_model_alias(NOMBRE_MODELO, "champion", version)
        cliente.set_registered_model_alias(NOMBRE_MODELO, "anterior", previo.version)
        cliente.delete_registered_model_alias(NOMBRE_MODELO, "challenger")
        decision = "promovido"
    else:
        decision = "rechazado_por_persona"
    cliente.set_tag(v.run_id, "decision", decision)
    cliente.set_tag(v.run_id, "decision_comentario", comentario[:500])
    _registrar(r["lote_disparo"], r["motivo"], {k: r[k] for k in (
        "run_id", "version_challenger", "version_champion", "lote_evaluacion", "costo_champion",
        "costo_challenger", "mae_champion", "mae_challenger", "regla_recomienda")}, decision, comentario)
    print(f"{decision}: champion = v{version if aprobar else previo.version}")
    return {"decision": decision, "champion": version if aprobar else str(previo.version)}


def rollback(version: str) -> None:
    """Vuelve el alias champion a una version anterior (sin reconstruir la imagen)."""
    _, cliente = _cliente()
    previo = cliente.get_model_version_by_alias(NOMBRE_MODELO, "champion")
    cliente.set_registered_model_alias(NOMBRE_MODELO, "champion", version)
    print(f"rollback: champion v{previo.version} -> v{version}. La API lo toma en "
          f"<= MODELO_REFRESCO_S segundos (o con POST /recargar).")


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    e = sub.add_parser("entrenar")
    e.add_argument("--motivo", required=True)
    e.add_argument("--lote-fin", required=True)
    e.add_argument("--lote-eval", required=True)
    e.add_argument("--lote-disparo", default="")
    for nombre in ("promover", "rechazar"):
        p = sub.add_parser(nombre)
        p.add_argument("--version", required=True)
        p.add_argument("--comentario", default="")
    rb = sub.add_parser("rollback")
    rb.add_argument("--version", required=True)
    a = ap.parse_args()
    if a.cmd == "entrenar":
        r = entrenar(a.motivo, a.lote_fin, a.lote_eval, a.lote_disparo)
        print(json.dumps(r, indent=1))
        print("::" + json.dumps({"outputs": r}) + "::")
    elif a.cmd in ("promover", "rechazar"):
        r = decidir(a.version, a.cmd == "promover", a.comentario)
        print("::" + json.dumps({"outputs": r}) + "::")
    else:
        rollback(a.version)


if __name__ == "__main__":
    main()
