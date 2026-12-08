"""Monitoreo de un lote (lo ejecuta kestra/monitoreo.yml despues de cada lote).

Respeta el horizonte: al terminar el lote k solo se conocen sus ENTRADAS y sus
PREDICCIONES (sistema, modelo, datos, deriva). Su target (salidas en los
60 min siguientes) llega despues; por eso el desempeno que se calcula en esta
corrida es el del lote anterior (k-1), cuyo target ya llego.

    python scripts/produccion/monitorear_lote.py --lote L03 --lote-target L02
    python scripts/produccion/monitorear_lote.py --lote-target L10      (cierre)

Escribe ECOBICI.PRODUCCION.MONITOREO y .ALERTAS y emite para Kestra:
    reentrenar (bool), motivo, lote_eval, lote_fin_entrenamiento
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ))

import joblib  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from api.esquemas import MAX_CONTEO_15M, MAX_CONTEO_60M  # noqa: E402
from monitoreo import alertas as A  # noqa: E402
from monitoreo import deriva as D  # noqa: E402
from src import pipeline as P  # noqa: E402
from src.datos import consulta_en, ejecutar, escribir  # noqa: E402
from src.lotes import LOTES, POR_ID, a_entrada  # noqa: E402

RANGOS = {"salidas": (0, MAX_CONTEO_15M), "llegadas": (0, MAX_CONTEO_15M),
          "salidas_lag_15m": (0, MAX_CONTEO_15M), "llegadas_lag_15m": (0, MAX_CONTEO_15M),
          "salidas_ultima_hora": (0, MAX_CONTEO_60M), "llegadas_ultima_hora": (0, MAX_CONTEO_60M),
          "capacidad_actual": (1, 150), "latitud": (19.0, 19.8), "longitud": (-99.5, -98.8)}
K_CAMIONES = 10
TIPOS_DATOS = ("sistema", "modelo", "datos", "deriva")
TIPOS_TARGET = ("desempeno", "negocio", "subgrupo")


def _predicciones(lote: str) -> pd.DataFrame:
    p = consulta_en(f"""SELECT estacion_codigo, fecha, franja_key, prediccion, decision,
                               modelo_version, respaldo, ts_prediccion
                        FROM PREDICCIONES WHERE lote_id = '{lote}'""")
    # si un lote se reproceso, vale la ultima prediccion de cada llave
    p = p.sort_values("ts_prediccion").drop_duplicates(
        ["estacion_codigo", "fecha", "franja_key"], keep="last")
    p["fecha"] = pd.to_datetime(p["fecha"])
    return p


def _entradas(lote: str) -> pd.DataFrame:
    e = consulta_en(f"SELECT * FROM LOTES_ENTRADA WHERE lote_id = '{lote}'")
    e["fecha"] = pd.to_datetime(e["fecha"])
    return e


def _filas(lote, tipo, d: dict, feature=None, detalle=None):
    return [{"lote_id": lote, "tipo": tipo, "metrica": k, "feature": feature,
             "valor": None if v is None else float(v), "detalle": detalle} for k, v in d.items()]


def metricas_de_datos(lote: str, ref: pd.DataFrame, vistas: set) -> tuple[list, dict, pd.DataFrame]:
    e, p = _entradas(lote), _predicciones(lote)
    s = consulta_en(f"SELECT endpoint, codigo, latencia_ms FROM SOLICITUDES WHERE lote_id = '{lote}'")
    df = e.merge(p, on=["estacion_codigo", "fecha", "franja_key"], how="left")
    filas = []
    # sistema
    pl = s[s["endpoint"] == "/predecir_lote"]
    n_por_sol = len(p) / max(len(pl), 1)
    sis = {
        "solicitudes": len(s), "filas_predichas": len(p),
        "latencia_p50_ms": float(pl["latencia_ms"].median()) if len(pl) else None,
        "latencia_p95_ms": float(pl["latencia_ms"].quantile(.95)) if len(pl) else None,
        "latencia_p95_ms_por_1000": (float(pl["latencia_ms"].quantile(.95)) / n_por_sol * 1000
                                     if len(pl) else None),
        "tasa_4xx": float(((s["codigo"] >= 400) & (s["codigo"] < 500)).mean()) if len(s) else 0.0,
        "tasa_5xx": float((s["codigo"] >= 500).mean()) if len(s) else 0.0,
        "disponibilidad": float((s["codigo"] < 500).mean()) if len(s) else 0.0,
        "filas_sin_prediccion_pct": float(df["prediccion"].isna().mean() * 100),
    }
    filas += _filas(lote, "sistema", sis)
    # modelo (distribucion de predicciones y de decisiones)
    mod = {"prediccion_media": p["prediccion"].mean(), "prediccion_p50": p["prediccion"].median(),
           "prediccion_p90": p["prediccion"].quantile(.9),
           "fraccion_respaldo": p["respaldo"].astype(bool).mean()}
    for dec, frac in p["decision"].value_counts(normalize=True).items():
        mod[f"tasa_{dec}"] = frac
    filas += _filas(lote, "modelo", mod, detalle=",".join(sorted(p["modelo_version"].astype(str).unique())))
    # datos
    cal = D.calidad_de_datos(df, vistas, RANGOS)
    for k, v in cal.items():
        metrica, _, feat = k.partition("__")
        filas += _filas(lote, "datos", {metrica: v}, feature=feat or None)
    # deriva
    der = D.deriva_de_datos(ref, df)
    for _, r in der.iterrows():
        filas += _filas(lote, "deriva", {"psi": r["psi"], f"{r['prueba']}_estadistico": r["estadistico"],
                                         f"{r['prueba']}_p_valor": r["p_valor"]},
                        feature=r["feature"], detalle=r["rol"])
    return filas, {**sis, **mod, **cal}, der


def metricas_de_desempeno(lote: str, perfil) -> tuple[list, dict]:
    e, p = _entradas(lote), _predicciones(lote)
    t = consulta_en(f"SELECT * FROM LOTES_TARGET WHERE lote_id = '{lote}'")
    t["fecha"] = pd.to_datetime(t["fecha"])
    llaves = ["estacion_codigo", "fecha", "franja_key"]
    df = e.merge(p, on=llaves).merge(t.drop(columns=["lote_id", "deriva_inducida"]), on=llaves)
    df = df[df["y_salidas_prox_60m"].notna()]
    y, yhat = df["y_salidas_prox_60m"].to_numpy(float), df["prediccion"].to_numpy(float)
    base = perfil.predict(a_entrada(df))
    df["base"] = base
    mm, mb = P.metricas(y, yhat), P.metricas(y, base)
    nada = P.costo_asimetrico(y, np.zeros_like(y))
    des = {"mae": mm["mae"], "rmse": mm["rmse"], "costo_modelo": mm["costo_asimetrico"],
           "bicis_no_anticipadas_media": mm["bicis_no_anticipadas_media"],
           "sesgo_medio": float(np.mean(yhat - y)), "filas_evaluadas": len(df)}
    neg = {"costo_modelo": mm["costo_asimetrico"], "costo_linea_base": mb["costo_asimetrico"],
           "costo_no_anticipar": nada, "mae_linea_base": mb["mae"],
           "ahorro_vs_linea_base_pct": 100 * (1 - mm["costo_asimetrico"] / mb["costo_asimetrico"]),
           "ahorro_vs_no_anticipar_pct": 100 * (1 - mm["costo_asimetrico"] / nada),
           "bicis_no_anticipadas_modelo": float(np.clip(y - yhat, 0, None).sum()),
           "bicis_no_anticipadas_linea_base": float(np.clip(y - base, 0, None).sum()),
           "bicis_no_anticipadas_no_anticipar": float(y.sum())}
    # metrica operativa: recall@10 de estaciones que entran en estado critico (con inventario GBFS)
    op = df[df["bicis_al_cierre"].notna() & df["y_critica_prox_60m"].notna()].copy()
    if len(op):
        cap = np.maximum(op["capacidad_en_snapshot"].fillna(op["capacidad_actual"]).to_numpy(float), 1)
        no_critica = (op["bicis_al_cierre"] > 0) & (op["anclajes_al_cierre"] > 0)
        op = op[no_critica.to_numpy()]
        cap = cap[no_critica.to_numpy()]
        op["score_modelo"] = (0.1 * cap - (op["bicis_al_cierre"] - op["prediccion"])) / cap
        op["score_base"] = (0.1 * cap - (op["bicis_al_cierre"] - op["base"])) / cap
        for nombre in ("modelo", "base"):
            r = P.recall_at_k(op, f"score_{nombre}", k=K_CAMIONES)
            if len(r):
                neg[f"recall_at_10_{'modelo' if nombre == 'modelo' else 'linea_base'}"] = \
                    r["aciertos"].sum() / r["posibles"].sum()
        neg["filas_con_inventario_pct"] = 100 * len(op) / len(df)
    filas = _filas(lote, "desempeno", des) + _filas(lote, "negocio", neg)
    # subgrupos: tamano de la estacion y zona (centro vs periferia)
    df["zona"] = np.where(np.hypot(df["latitud"] - 19.4326, df["longitud"] + 99.1332) < 0.03,
                          "centro", "periferia")
    df.loc[df["latitud"].isna(), "zona"] = "sin dato"
    for col in ("tamano", "zona"):
        for g, d in df.groupby(col, observed=True):
            yy, pp = d["y_salidas_prox_60m"].to_numpy(float), d["prediccion"].to_numpy(float)
            filas += _filas(lote, "subgrupo", {
                "mae": float(np.mean(np.abs(yy - pp))), "costo_modelo": P.costo_asimetrico(yy, pp),
                "bicis_no_anticipadas_media": float(np.mean(np.clip(yy - pp, 0, None))),
                "tasa_reponer": float((d["decision"] == "reponer").mean()),
                "salidas_media": float(yy.mean()), "filas": len(d)}, feature=f"{col}={g}")
    return filas, {**des, **neg}


def _historial(antes_de: str) -> pd.DataFrame:
    """Costos de los lotes anteriores desde el ultimo reentrenamiento (la ventana se reinicia)."""
    h = consulta_en("""SELECT lote_id, metrica, valor FROM MONITOREO
                       WHERE tipo = 'negocio' AND metrica IN ('costo_modelo', 'costo_linea_base')""")
    if h.empty:
        return pd.DataFrame(columns=["lote_id", "costo_modelo", "costo_linea_base"])
    h = h.pivot_table(index="lote_id", columns="metrica", values="valor").reset_index()
    h = h[h["lote_id"] < antes_de].sort_values("lote_id")
    r = consulta_en("SELECT MAX(lote_evaluacion) AS ultimo FROM REENTRENAMIENTOS "
                    "WHERE decision <> 'pendiente'")
    ultimo = r["ultimo"].iloc[0] if len(r) else None
    if ultimo:
        h = h[h["lote_id"] > ultimo]
    return h


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lote", default="", help="lote recien predicho (datos, sistema, deriva)")
    ap.add_argument("--lote-target", default="", help="lote cuyo target ya llego (desempeno)")
    a = ap.parse_args()
    ahora = datetime.now(timezone.utc).replace(tzinfo=None)
    ref = D.cargar_referencia()
    perfil = joblib.load(RAIZ / "api" / "respaldo" / "perfil_estacional.joblib")
    vistas = {str(e) for e in perfil.perfil_.tablas_[-1].index.get_level_values(0).unique()}
    filas, alertas, salida = [], [], {"reentrenar": False, "motivo": "", "lote_eval": "",
                                      "lote_fin_entrenamiento": ""}

    if a.lote:
        f, m, der = metricas_de_datos(a.lote, ref, vistas)
        filas += f
        alertas += A.evaluar(a.lote, {k: v for k, v in m.items() if k not in ("mae",)}, der,
                             pd.DataFrame(columns=["costo_modelo", "costo_linea_base"]))
        ent = bool(der["alerta"].any())
        salida["deriva_datos"] = ent
        salida["psi_max"] = float(der.loc[der["rol"] == "alerta", "psi"].max())
    if a.lote_target:
        f, m = metricas_de_desempeno(a.lote_target, perfil)
        filas += f
        al = A.evaluar(a.lote_target, m, None, _historial(a.lote_target))
        alertas += al
        u = A.umbrales()
        der_t = consulta_en(f"""SELECT MAX(valor) AS psi FROM MONITOREO WHERE lote_id = '{a.lote_target}'
                                AND tipo = 'deriva' AND metrica = 'psi' AND detalle = 'alerta'""")
        entradas_cambian = bool(len(der_t) and der_t["psi"].iloc[0] is not None
                                and der_t["psi"].iloc[0] > u["psi_alerta"])
        cae = m["costo_modelo"] > u["costo_lote_umbral"]
        diag, accion = D.diagnostico(entradas_cambian, cae)
        filas += _filas(a.lote_target, "desempeno", {"diagnostico_cae": float(cae),
                                                     "diagnostico_entradas_cambian": float(entradas_cambian)},
                        detalle=f"{diag} | {accion}")
        disparo = [x for x in al if x["dispara_reentrenamiento"]]
        if disparo:
            ids = [l.id for l in LOTES]
            i = ids.index(a.lote_target)
            salida.update(reentrenar=True, lote_eval=a.lote_target,
                          lote_fin_entrenamiento=ids[i - 1] if i > 0 else "",
                          motivo=f"{disparo[0]['alerta_id']}: costo {m['costo_modelo']:.3f} > "
                                 f"{u['costo_lote_umbral']:.3f} en {u['lotes_consecutivos']} lotes "
                                 f"seguidos (hasta {a.lote_target}); diagnostico: {diag}")
        salida.update(diagnostico=diag, costo_modelo=m["costo_modelo"],
                      costo_linea_base=m["costo_linea_base"], mae=m["mae"])

    # idempotencia: reemplaza lo calculado antes para estos lotes
    borrar = []
    if a.lote:
        borrar.append(f"(lote_id = '{a.lote}' AND tipo IN {TIPOS_DATOS})")
    if a.lote_target:
        borrar.append(f"(lote_id = '{a.lote_target}' AND tipo IN {TIPOS_TARGET})")
    ejecutar(f"DELETE FROM MONITOREO WHERE {' OR '.join(borrar)};")
    lotes_al = [x for x in (a.lote, a.lote_target) if x]
    ejecutar("DELETE FROM ALERTAS WHERE " + " OR ".join(
        [f"(lote_id = '{a.lote}' AND alerta_id NOT IN ('mae_sobre_cv','costo_sobre_umbral','peor_que_linea_base'))"] * bool(a.lote)
        + [f"(lote_id = '{a.lote_target}' AND alerta_id IN ('mae_sobre_cv','costo_sobre_umbral','peor_que_linea_base'))"] * bool(a.lote_target)) + ";")
    mon = pd.DataFrame(filas)
    mon.insert(1, "ts_calculo", ahora)
    escribir(mon, "MONITOREO")
    if alertas:
        al = pd.DataFrame(alertas)
        al.insert(1, "ts_alerta", ahora)
        escribir(al, "ALERTAS")
    for x in alertas:  # la alerta queda en el log de Kestra
        print(f"ALERTA [{x['severidad']}] lote {x['lote_id']} {x['alerta_id']}"
              f"{' (' + x['feature'] + ')' if x['feature'] else ''}: {x['valor']} | umbral {x['umbral']}"
              f" -> {x['destinatario']}: {x['accion']}")
    print(f"monitoreo: {len(filas)} metricas, {len(alertas)} alertas ({', '.join(lotes_al)})")
    print(json.dumps(salida, indent=1, default=str))
    print("::" + json.dumps({"outputs": salida}, default=str) + "::")


if __name__ == "__main__":
    main()
