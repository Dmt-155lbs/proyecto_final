"""Deriva de datos (PSI + KS / chi2) y deriva conceptual (metrica vs CV).

Referencia: monitoreo/referencia.parquet, 200 000 filas del train muestreadas
por dia (misma proporcion de cada dia del ano), con la prediccion del champion.

Que se monitorea y por que
--------------------------
- FEATURES_ALERTA: las de flujo (salidas, llegadas y sus rezagos) y la
  prediccion. Son las que cambian si cambia la demanda o la fuente de datos.
- FEATURES_CALENDARIO: se calculan pero NO alertan. Un lote de 3 dias contiene
  3 dias de la semana por construccion, asi que su PSI frente a un ano entero
  siempre es alto (deriva esperada, no un problema).
- Atributos de la estacion (lat, lon, capacidad, tamano): se vigilan como
  calidad de datos (faltantes, categorias no vistas), no como deriva.

PSI: 10 cubetas por cuantiles de la referencia. Las features de conteo tienen
muchos ceros (la mediana de `salidas` es 0), por eso los cortes repetidos se
fusionan y el 0 queda en su propia cubeta. Umbrales convencionales (Siddiqi,
2006): < 0,10 estable; 0,10-0,25 advertencia; > 0,25 cambio importante. El
notebook 07 verifica con la simulacion que con 0,25 los lotes reales no alertan.

KS y chi2 son el respaldo: con ~200 000 filas por lado cualquier diferencia
minima da p < 0,001, asi que el p-valor solo no sirve para alertar. Se reporta
el estadistico (D de KS, V de Cramer) como tamano del efecto.
"""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
from scipy import stats

RUTA_REFERENCIA = Path(__file__).resolve().parent / "referencia.parquet"

FEATURES_ALERTA = [
    "salidas", "llegadas", "salidas_lag_15m", "llegadas_lag_15m",
    "salidas_ultima_hora", "llegadas_ultima_hora", "salidas_mismo_momento_ayer",
    "salidas_mismo_momento_semana_pasada", "llegadas_mismo_momento_semana_pasada",
    "prediccion",
]
FEATURES_CALENDARIO = ["hora", "dia_semana", "es_fin_de_semana", "es_feriado",
                       "es_dia_laboral", "es_hora_pico"]
CATEGORICAS = ["periodo_del_dia", "tamano"]
ATRIBUTOS = ["latitud", "longitud", "capacidad_actual"]

PSI_ADVERTENCIA = 0.10
PSI_ALERTA = 0.25
EPS = 1e-4


def cargar_referencia(ruta: Path = RUTA_REFERENCIA) -> pd.DataFrame:
    return pd.read_parquet(ruta)


def cortes(ref: np.ndarray, n: int = 10) -> np.ndarray:
    """Cortes por cuantiles de la referencia, con el 0 en su propia cubeta."""
    ref = ref[~np.isnan(ref)]
    q = np.unique(np.quantile(ref, np.linspace(0, 1, n + 1)[1:-1]))
    if (ref == 0).mean() > 0.05:
        q = np.unique(np.concatenate([[0.5 if np.all(np.mod(ref, 1) == 0) else 1e-9], q[q > 0]]))
    return np.concatenate([[-np.inf], q, [np.inf]])


def psi(ref, act, n: int = 10) -> float:
    """Population Stability Index de una variable numerica."""
    ref = np.asarray(ref, dtype="float64")
    act = np.asarray(act, dtype="float64")
    act = act[~np.isnan(act)]
    if len(act) == 0:
        return float("nan")
    b = cortes(ref, n)
    p = np.histogram(ref[~np.isnan(ref)], b)[0] / max((~np.isnan(ref)).sum(), 1)
    a = np.histogram(act, b)[0] / len(act)
    p, a = np.clip(p, EPS, None), np.clip(a, EPS, None)
    return float(np.sum((a - p) * np.log(a / p)))


def psi_categorica(ref, act) -> float:
    ref, act = pd.Series(ref).astype(str), pd.Series(act).astype(str)
    cats = sorted(set(ref) | set(act))
    p = ref.value_counts(normalize=True).reindex(cats, fill_value=0).to_numpy()
    a = act.value_counts(normalize=True).reindex(cats, fill_value=0).to_numpy()
    p, a = np.clip(p, EPS, None), np.clip(a, EPS, None)
    return float(np.sum((a - p) * np.log(a / p)))


def ks(ref, act) -> tuple[float, float]:
    ref = np.asarray(ref, dtype="float64")
    act = np.asarray(act, dtype="float64")
    r = stats.ks_2samp(ref[~np.isnan(ref)], act[~np.isnan(act)])
    return float(r.statistic), float(r.pvalue)


def chi2(ref, act) -> tuple[float, float, float]:
    """(chi2, p-valor, V de Cramer) de una categorica."""
    t = pd.crosstab(np.r_[np.zeros(len(ref)), np.ones(len(act))],
                    np.r_[pd.Series(ref).astype(str), pd.Series(act).astype(str)])
    if t.shape[1] < 2:
        return 0.0, 1.0, 0.0
    c, p, _, _ = stats.chi2_contingency(t)
    v = np.sqrt(c / (t.to_numpy().sum() * (min(t.shape) - 1)))
    return float(c), float(p), float(v)


def deriva_de_datos(ref: pd.DataFrame, lote: pd.DataFrame) -> pd.DataFrame:
    """Una fila por feature: psi, prueba de respaldo y si alerta."""
    filas = []
    for f in FEATURES_ALERTA + FEATURES_CALENDARIO + ATRIBUTOS:
        if f not in lote.columns or f not in ref.columns:
            continue
        d, p = ks(ref[f], lote[f])
        v = psi(ref[f], lote[f])
        filas.append({"feature": f, "tipo": "numerica", "psi": v, "prueba": "ks",
                      "estadistico": d, "p_valor": p,
                      "alerta": f in FEATURES_ALERTA and v > PSI_ALERTA,
                      "advertencia": f in FEATURES_ALERTA and PSI_ADVERTENCIA < v <= PSI_ALERTA,
                      "rol": ("alerta" if f in FEATURES_ALERTA else
                              "calendario" if f in FEATURES_CALENDARIO else "atributo")})
    for f in CATEGORICAS:
        if f not in lote.columns:
            continue
        c, p, v_cramer = chi2(ref[f], lote[f])
        v = psi_categorica(ref[f], lote[f])
        filas.append({"feature": f, "tipo": "categorica", "psi": v, "prueba": "chi2",
                      "estadistico": v_cramer, "p_valor": p, "alerta": v > PSI_ALERTA,
                      "advertencia": PSI_ADVERTENCIA < v <= PSI_ALERTA, "rol": "categorica"})
    return pd.DataFrame(filas)


def calidad_de_datos(lote: pd.DataFrame, estaciones_vistas: set[str],
                     rangos: dict[str, tuple[float, float]]) -> dict:
    """% de faltantes por feature, valores fuera de rango y categorias no vistas."""
    out = {}
    for c in lote.columns:
        if c in rangos or c in ATRIBUTOS or c in FEATURES_ALERTA:
            out[f"faltantes_pct__{c}"] = float(lote[c].isna().mean() * 100)
    for c, (lo, hi) in rangos.items():
        if c in lote.columns:
            x = pd.to_numeric(lote[c], errors="coerce")
            out[f"fuera_de_rango_pct__{c}"] = float(((x < lo) | (x > hi)).mean() * 100)
    est = lote["estacion_codigo"].astype(str)
    out["estaciones_no_vistas_pct"] = float((~est.isin(estaciones_vistas)).mean() * 100)
    out["estaciones_no_vistas_n"] = int(est[~est.isin(estaciones_vistas)].nunique())
    return out


def diagnostico(entradas_cambian: bool, desempeno_cae: bool) -> tuple[str, str]:
    """Tabla 6.2 del enunciado: (diagnostico, accion)."""
    if entradas_cambian and not desempeno_cae:
        return ("deriva de datos sin impacto",
                "registrar y vigilar; revisar la fuente si persiste 3 lotes; NO reentrenar")
    if entradas_cambian and desempeno_cae:
        return ("deriva de datos con impacto",
                "revisar la fuente; si los datos son correctos, reentrenar con ventana reciente")
    if desempeno_cae:
        return ("deriva conceptual",
                "reentrenar con ventana reciente y mayor peso en los lotes nuevos; revisar features")
    return ("estable", "ninguna")
