"""Definicion y evaluacion de alertas (plantilla de la seccion 6.3).

Cada alerta: metrica, umbral, ventana, severidad, quien la recibe, accion.
Los umbrales de desempeno salen de dos fuentes y se justifican en el
notebook 07_analisis_monitoreo:

  - CV del PSet #3 (champion): MAE 1,757 +- 0,026 ; costo 3:1 2,389 +- 0,049.
    Es la referencia que pide el enunciado, pero la desviacion entre pliegues
    de ~100 dias subestima la variacion entre lotes de 3 dias (un lote con
    fin de semana tiene menos demanda y menos error). Por eso alerta como
    ADVERTENCIA y no dispara el reentrenamiento.
  - Variacion entre lotes de 3 dias del mes de test (octubre 2026, que el
    champion no vio): costo 3:1 2,428 +- 0,226 por lote. Umbral = media + 2 sd
    = 2,88. Es el disparador del reentrenamiento (2 lotes seguidos).
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd

RUTA_UMBRALES = Path(__file__).resolve().parent / "umbrales.json"


@dataclass(frozen=True)
class Alerta:
    id: str
    metrica: str
    umbral: str
    ventana: str
    severidad: str
    destinatario: str
    accion: str
    dispara_reentrenamiento: bool = False


def umbrales() -> dict:
    return json.loads(RUTA_UMBRALES.read_text(encoding="utf-8"))


def catalogo(u: dict | None = None) -> list[Alerta]:
    u = u or umbrales()
    return [
        Alerta("psi_alto", "PSI de una feature de flujo (salidas, llegadas, rezagos) o de la prediccion",
               f"> {u['psi_alerta']}", "1 lote", "Alta", "Equipo de datos",
               "Revisar la fuente (ingesta, cambio de formato, estaciones nuevas). Si el desempeno "
               "tambien cae, evaluar reentrenamiento. Sola NO reentrena."),
        Alerta("psi_advertencia", "PSI de una feature de flujo o de la prediccion",
               f"{u['psi_advertencia']} - {u['psi_alerta']}", "1 lote", "Baja", "Equipo de datos",
               "Registrar; revisar si se repite 3 lotes seguidos."),
        Alerta("mae_sobre_cv", "MAE del lote vs CV del PSet #3",
               f"> {u['mae_cv_media']:.3f} + 2 x {u['mae_cv_std']:.3f} = {u['mae_cv_umbral']:.3f}",
               "1 lote", "Media", "Equipo de modelo",
               "Advertencia de deriva conceptual. Mirar si coincide con feriado o fin de semana."),
        Alerta("costo_sobre_umbral", "Costo 3:1 por estacion-hora del lote",
               f"> {u['costo_lote_umbral']:.3f} (media + 2 sd de lotes de 3 dias del test)",
               f"{u['lotes_consecutivos']} lotes seguidos", "Alta", "Equipo de modelo",
               "Disparar reentrenamiento (reentrenamiento.yml) con ventana reciente.",
               dispara_reentrenamiento=True),
        Alerta("peor_que_linea_base", "Costo 3:1 del modelo vs linea base de negocio (perfil estacional)",
               ">= costo de la linea base", "2 lotes seguidos", "Critica",
               "Responsable de operacion de rebalanceo",
               "Criterio de retirada 1: activar el interruptor de respaldo (POST /respaldo)."),
        Alerta("faltantes", "% de faltantes de una feature de flujo",
               f"> {u['faltantes_pct']} %", "1 lote", "Alta", "Ingenieria de datos",
               "Revisar la ingesta y dbt; el pipeline imputa con la mediana, pero el error sube."),
        Alerta("estaciones_no_vistas", "% de filas de estaciones que no estaban en el train",
               f"> {u['no_vistas_pct']} %", "1 lote", "Media", "Equipo de modelo",
               "El perfil estacional cae a la media global para esas estaciones: incluirlas en el "
               "proximo reentrenamiento."),
        Alerta("latencia_p95", "Latencia p95 de /predecir_lote por fila",
               f"> {u['latencia_p95_ms_por_1000']} ms por 1000 filas", "1 lote", "Media",
               "Plataforma", "Revisar recursos del contenedor de la API."),
        Alerta("errores_5xx", "Tasa de respuestas 5xx", f"> {u['tasa_5xx']:.0%}", "1 lote", "Alta",
               "Plataforma", "Revisar logs de la API; si persiste, activar respaldo."),
        Alerta("disponibilidad", "Disponibilidad (solicitudes sin 5xx y /salud = ok)",
               f"< {u['disponibilidad']:.1%}", "1 lote", "Alta", "Plataforma",
               "Revisar el contenedor y MLflow."),
    ]


def tabla_alertas() -> pd.DataFrame:
    return pd.DataFrame([asdict(a) for a in catalogo()])


def evaluar(lote_id: str, m: dict, deriva: pd.DataFrame, historial: pd.DataFrame,
            u: dict | None = None) -> list[dict]:
    """Devuelve las alertas disparadas por un lote.

    m          metricas del lote (las que se guardan en MONITOREO)
    deriva     salida de deriva.deriva_de_datos
    historial  metricas de los lotes anteriores (columnas lote_id, costo_modelo,
               costo_linea_base), en orden; se usa para las ventanas de 2 lotes
    """
    u = u or umbrales()
    cat = {a.id: a for a in catalogo(u)}
    out = []

    def disparar(aid, valor, feature=None):
        a = cat[aid]
        out.append({"lote_id": lote_id, "alerta_id": aid, "metrica": a.metrica, "feature": feature,
                    "valor": None if valor is None else float(valor), "umbral": a.umbral,
                    "ventana": a.ventana, "severidad": a.severidad,
                    "destinatario": a.destinatario, "accion": a.accion,
                    "dispara_reentrenamiento": a.dispara_reentrenamiento})

    # deriva de datos
    if deriva is not None and len(deriva):
        for _, r in deriva[deriva["alerta"]].iterrows():
            disparar("psi_alto", r["psi"], r["feature"])
        for _, r in deriva[deriva["advertencia"]].iterrows():
            disparar("psi_advertencia", r["psi"], r["feature"])
    # calidad
    for k, v in m.items():
        if k.startswith("faltantes_pct__") and v > u["faltantes_pct"]:
            disparar("faltantes", v, k.split("__", 1)[1])
    if m.get("estaciones_no_vistas_pct", 0) > u["no_vistas_pct"]:
        disparar("estaciones_no_vistas", m["estaciones_no_vistas_pct"])
    # sistema
    if m.get("latencia_p95_ms_por_1000") is not None and \
            m["latencia_p95_ms_por_1000"] > u["latencia_p95_ms_por_1000"]:
        disparar("latencia_p95", m["latencia_p95_ms_por_1000"])
    if m.get("tasa_5xx", 0) > u["tasa_5xx"]:
        disparar("errores_5xx", m["tasa_5xx"])
    if m.get("disponibilidad", 1) < u["disponibilidad"]:
        disparar("disponibilidad", m["disponibilidad"])
    # desempeno (solo si el target del lote ya llego)
    if m.get("mae") is not None:
        if m["mae"] > u["mae_cv_umbral"]:
            disparar("mae_sobre_cv", m["mae"])
        n = u["lotes_consecutivos"]
        costos = list(historial["costo_modelo"].tail(n - 1)) + [m["costo_modelo"]]
        if len(costos) >= n and all(c > u["costo_lote_umbral"] for c in costos):
            disparar("costo_sobre_umbral", m["costo_modelo"])
        peor = list((historial["costo_modelo"] >= historial["costo_linea_base"]).tail(1)) + \
            [m["costo_modelo"] >= m["costo_linea_base"]]
        if len(peor) >= 2 and all(peor):
            disparar("peor_que_linea_base", m["costo_modelo"] - m["costo_linea_base"])
    return out
